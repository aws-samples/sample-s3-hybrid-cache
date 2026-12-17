# DV_GROUP=T52 DV_ORDER=0510 DV_LINES=5 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T52
DV_ORDER=0510
DV_LINES=5
T51_PROXY="${T51_PROXY:-${T40_PROXY:-${DV_P1}}}"
# ── T52: overwriting a cached object must not lose it a cycle later ──────────
#
# Covers two defects fixed in 2.6.4-rc1 (the same-length collision and the length-changing leak below), both of which came
# out of a code review rather than a test, and neither of which any existing group
# could see.
#
# THE SAME-LENGTH COLLISION — the one with a customer-visible symptom. The re-PUT path deletes the
# old `.bin` and writes a `Remove` journal entry for its offsets, then republishes
# a new `.bin` at the SAME offsets (a `.bin` path is derived from key + offsets, so
# a same-length overwrite reuses it) and writes the `.meta` directly. The
# consolidator's `Remove` arm matched on `(start, end)` with no timestamp guard, so
# one consolidation cycle later it stripped the range that had just been published
# — emptying `ranges` on a `.meta` that was correct when written.
#
# **WHY THE WAIT IS THE EXPERIMENT.** Read-after-write holds until the cycle runs,
# so an immediate GET passes on the broken binary. The defect only appears once
# consolidation catches up, which is why it presents as an INTERMITTENT
# post-overwrite cache miss and why no existing assertion caught it. T52a
# deliberately asserts the immediate read (establishing that the write itself is
# fine, so a later failure is attributable to consolidation and not to the PUT),
# then T52b/T52c assert the state AFTER a wait past `consolidation_interval`.
# Shortening that wait disarms the group.
#
# THE LENGTH-CHANGING LEAK — the streaming PUT path credited a new copy without debiting the one it
# replaced, so a LENGTH-CHANGING overwrite left the old `.bin` on disk, unreachable
# and still counted. Same-length overwrites were accidentally correct (the
# republished path is identical, so the credit is suppressed), which is why T52d
# changes the length deliberately. A fixture that overwrote at the same size would
# pass whatever the code does.
#
# Both assertions read shared-storage state (`.meta`, the `.bin` files) rather than
# a per-instance counter, so no proxy pinning is required for correctness here —
# but the PUTs are pinned anyway so the `.meta` is written by a known instance.
#
# ── NOT SHOWN FAILING FIRST. T52b/T52c ARE CURRENTLY VACUOUS. ────────────────
#
# Stated plainly because a green group reads as evidence and this one is not.
# Measured, not suspected: two fleet runs with the SAME script (sha256
# unchanged) against binaries differing only in the timestamp guard —
# present, then removed with nothing else changed and verified absent by an
# inverted provenance grep on all three instances — produced BYTE-IDENTICAL
# results, `186 passed, 20 failed`, with T52a-T52e passing both times.
#
# The group cannot see the missing-guard defect because the defect cannot currently be
# provoked. `signed_put_handler.rs:3062` invalidates the cache before the
# buffered store runs, and `invalidate_cache_hierarchy` removes the `.meta`
# (`cache.rs:2477`), so the store's `metadata_file_path.exists()` guard is false,
# its remove+debit block is skipped, and NO `Remove` journal entry is written on a
# re-PUT. Nothing collides with the republished range. The collision fix is therefore
# defensive, not live — and the attempt to show T52 failing is what established
# that, correcting a "live, highest-priority" severity claim that was already
# written down.
#
# THE LEVER IS THE PRE-PUT INVALIDATION, NOT A FIXTURE CHANGE. Once the pre-PUT invalidation
# stops deleting the `.meta`, `Remove` entries start appearing on re-PUTs and
# T52b/T52c should go red without the guard. That change is not done until that red
# side is captured — re-running T52 is part of its acceptance.
#
# T52d/T52e (the length-changing leak) are equally unproven; their lever is reverting the
# remove+debit call added to `store_streamed_write_cache_metadata`, which should
# make T52e's `.bin` count grow.
#
# What the runs DO establish: a real same-length overwrite and a real
# length-changing overwrite both go through the proxy, read back byte-exact, and
# the entry survives 20s of consolidation. Genuine happy-path coverage. Not defect
# reproduction. Do not cite this group as evidence that either defect is fixed.
echo ""
echo "T52: overwriting a cached object must survive the next consolidation cycle (same-length collision, length-changing leak)"
echo "  GROUP_START_EPOCH T52 $(date +%s)"

T52_CV="$(dv_cache_volume_why)"
if [[ -n "$T52_CV" ]]; then
    notrun "T52a: ${T52_CV}, so the overwrite assertions cannot inspect the .meta"
    for t52_skipped in T52b T52c T52d T52e; do
        notrun "${t52_skipped}: ${T52_CV}; skipped"
    done
elif [[ ! -d "$CACHE_DIR/metadata/$BUCKET" || ! -r "$CACHE_DIR/metadata/$BUCKET" ]]; then
    notrun "T52a: PRECONDITION MISSING — ${CACHE_DIR}/metadata/${BUCKET} is not readable here, so the overwrite assertions cannot inspect .meta (same requirement as T21/T45/T49/T51)"
    for t52_skipped in T52b T52c T52d T52e; do
        notrun "${t52_skipped}: skipped — cache directory not readable"
    done
else
    T52_KEY="$(dv_key t52-overwrite.bin)"
    T52_V1="${WORKDIR}/t52-v1.bin"
    T52_V2="${WORKDIR}/t52-v2.bin"
    T52_V3="${WORKDIR}/t52-v3.bin"
    T52_OUT="${WORKDIR}/t52-out.bin"
    # v1 and v2 are the SAME length: that is what makes the republished range reuse
    # the removed range's offsets, which is the same-length collision. v3 differs in
    # length, which is what exercises the length-changing leak.
    dd if=/dev/urandom of="$T52_V1" bs=1M count=4 2>/dev/null
    dd if=/dev/urandom of="$T52_V2" bs=1M count=4 2>/dev/null
    dd if=/dev/urandom of="$T52_V3" bs=1M count=6 2>/dev/null

    # PINNED — both T52 PUTs go through ${T51_PROXY} via HTTP_PROXY.
    T52_WT_BEFORE=$(wt_setup_abandoned "$T51_PROXY")
    HTTP_PROXY="$(dv_px "${T51_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3 cp "$T52_V1" "s3://${BUCKET}/${T52_KEY}" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null
    # The overwrite. Same key, same length.
    HTTP_PROXY="$(dv_px "${T51_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3 cp "$T52_V2" "s3://${BUCKET}/${T52_KEY}" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null

    # T52a: the immediate read. Establishes that the overwrite itself is sound, so a
    # T52b/T52c failure is attributable to consolidation rather than to the write.
    rm -f "$T52_OUT"
    HTTP_PROXY="$(dv_px "${T51_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3 cp "s3://${BUCKET}/${T52_KEY}" "$T52_OUT" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null
    if [[ -f "$T52_OUT" ]] && cmp -s "$T52_V2" "$T52_OUT"; then
        pass "T52a: immediately after the same-length overwrite the object reads back byte-exact (read-after-write holds)"
    else
        fail "T52a: the object did NOT read back byte-exact immediately after the same-length overwrite — the overwrite itself is broken, so T52b/T52c below are not attributable to consolidation"
    fi

    # Wait past one consolidation cycle plus slack. This is the experiment.
    T52_WAIT="${T52_WAIT:-20}"
    sleep "$T52_WAIT"

    # T52b: the direct assertion — `ranges` must still be non-empty. This is the
    # exact state the defect corrupted, read from shared storage rather than
    # inferred from a request.
    T52_WT_AFTER=$(wt_setup_abandoned "$T51_PROXY")
    T52_META=$(find_cache_meta "t52-overwrite.bin" | head -1)
    if [[ -z "$T52_META" ]]; then
        fail "T52b: no .meta found for ${T52_KEY} after the overwrite and a ${T52_WAIT}s wait — the entry is gone entirely. $(wt_setup_note "$(wt_setup_verdict "$T52_WT_BEFORE" "$T52_WT_AFTER")" "$T52_WT_BEFORE" "$T52_WT_AFTER" "${T51_PROXY} (pinned)"). NOT RE-SEEDED: the overwrite of a staged entry by a second PUT to the SAME key is the experiment, so a fresh key has nothing to overwrite"
        notrun "T52c: skipped — no .meta to inspect"
    else
        T52_RANGES=$(python3 -c "
import json
try:
    m = json.load(open('$T52_META'))
    print(len(m.get('ranges', [])))
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)
        if [[ "$T52_RANGES" == "UNREADABLE" ]]; then
            fail "T52b: could not parse ${T52_META} — fixture failure, not an overwrite verdict"
        elif (( T52_RANGES >= 1 )) 2>/dev/null; then
            pass "T52b: .meta still lists ${T52_RANGES} range(s) ${T52_WAIT}s after the same-length overwrite (consolidation did not strip the republished range)"
        else
            fail "T52b: .meta 'ranges' is EMPTY ${T52_WAIT}s after the same-length overwrite — the Remove journal entry written for the replaced copy stripped the republished range. The object's bytes are on disk but unreferenced, so the next GET is a miss"
        fi

        # T52c: the customer-visible consequence. A cache hit, byte-exact.
        rm -f "$T52_OUT"
        T52_XCACHE=$(HTTP_PROXY="$(dv_px "${T51_PROXY}")" NO_PROXY="169.254.169.254" \
            aws s3api get-object --bucket "$BUCKET" --key "$T52_KEY" \
            --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --debug "$T52_OUT" 2>&1 \
            | grep -oiE 'x-cache.{0,12}' | head -1 || true)
        if [[ -f "$T52_OUT" ]] && cmp -s "$T52_V2" "$T52_OUT"; then
            pass "T52c: ${T52_WAIT}s after the overwrite the object still reads back byte-exact (x-cache='${T52_XCACHE:-absent}')"
        else
            fail "T52c: the object did NOT read back byte-exact ${T52_WAIT}s after the same-length overwrite (x-cache='${T52_XCACHE:-absent}') — the intermittent post-overwrite miss the guard prevents"
        fi
    fi

    # T52d/T52e: the length-changing overwrite (the leak). The new range has
    # different offsets, so it is a genuinely different `.bin` and the old one must
    # be both deleted and debited.
    T52_BINS_BEFORE=$(find_cache_bins "t52-overwrite.bin" | wc -l | tr -d ' ')
    HTTP_PROXY="$(dv_px "${T51_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3 cp "$T52_V3" "s3://${BUCKET}/${T52_KEY}" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null
    rm -f "$T52_OUT"
    HTTP_PROXY="$(dv_px "${T51_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3 cp "s3://${BUCKET}/${T52_KEY}" "$T52_OUT" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null
    if [[ -f "$T52_OUT" ]] && cmp -s "$T52_V3" "$T52_OUT"; then
        pass "T52d: after a length-changing overwrite (4 MiB -> 6 MiB) the object reads back byte-exact"
    else
        fail "T52d: the object did NOT read back byte-exact after the length-changing overwrite"
    fi

    # T52e: the superseded `.bin` must be gone. Its offsets differ from the new
    # range's, so the streaming path had to delete it explicitly — before the fix it
    # was left on disk, unreachable and still counted.
    sleep 3
    T52_BINS_AFTER=$(find_cache_bins "t52-overwrite.bin" | wc -l | tr -d ' ')
    if (( T52_BINS_AFTER <= T52_BINS_BEFORE )) 2>/dev/null; then
        pass "T52e: the superseded range file did not accumulate across the length-changing overwrite (${T52_BINS_BEFORE} -> ${T52_BINS_AFTER} .bin files)"
    else
        fail "T52e: .bin files for the key GREW ${T52_BINS_BEFORE} -> ${T52_BINS_AFTER} across the length-changing overwrite — the previous copy was neither deleted nor debited. It is unreachable, because 'ranges' was replaced wholesale, and still counted against the write-cache allocation"
    fi

    rm -f "$T52_V1" "$T52_V2" "$T52_V3" "$T52_OUT"
fi

