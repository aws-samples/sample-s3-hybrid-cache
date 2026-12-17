# DV_GROUP=T49 DV_ORDER=0480 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T49
DV_ORDER=0480
DV_LINES=2
# ── T49: T10/T25 cache-presence assertions ─────────────────────────────────────────────────────────────
#
# T10 and T25 assert byte-exactness only, which proves S3 returned the right
# bytes but says nothing about whether either upload was write-through cached.
# Before this group, T42c was the only assertion in the entire suite that checked
# for a cache entry after an upload — the largest single-part upload paths (256
# MiB and 512 MiB) could silently stop being cached with the suite reporting all
# green, which is exactly the write-cache accounting outage this group exists to
# catch. Reuses the SAME keys T10/T25 already wrote earlier in this run; no new
# upload is issued here. Polls up to 20s for .meta to appear (journal writes are
# not synchronous with the PUT response — the T44e pattern).
#
# Gated on CACHE_DIR readability, same precondition as T21/T42c/T45: fails
# loudly naming the missing precondition rather than skipping silently.
echo ""
echo "T49: T10/T25 cache-presence assertions"
echo "  GROUP_START_EPOCH T49 $(date +%s)"
T49_CV="$(dv_cache_volume_why)"
if [[ -n "$T49_CV" ]]; then
    notrun "T49a: ${T49_CV}, so whether T10's 256 MiB PUT was write-through cached cannot be read"
    notrun "T49b: ${T49_CV}, so whether T25's 512 MiB PUT was write-through cached cannot be read"
elif [[ ! -d "$CACHE_DIR/metadata/$BUCKET" || ! -r "$CACHE_DIR/metadata/$BUCKET" ]]; then
    notrun "T49a: PRECONDITION MISSING — ${CACHE_DIR}/metadata/${BUCKET} is not readable here, so T10/T25 cache presence cannot be checked (same requirement as T21/T42c/T45)"
    notrun "T49b: skipped — cache directory not readable"
else
    T49A_META=""
    for _ in $(seq 1 20); do
        T49A_META=$(find_cache_meta "t10.bin" | head -1)
        [[ -n "$T49A_META" ]] && break
        sleep 1
    done
    if [[ -n "$T49A_META" ]]; then
        pass "T49a: T10's 256 MiB single-part PUT is write-through cached (.meta present)"
    else
        fail "T49a: no .meta appeared for ${RUN_ID}/t10.bin within 20s — T10's PUT round-tripped byte-exact but was not write-through cached. $(wt_setup_note "$(wt_setup_verdict "${T10_WT_BEFORE:-UNREADABLE}" "${T10_WT_AFTER:-UNREADABLE}")" "${T10_WT_BEFORE:-UNREADABLE}" "${T10_WT_AFTER:-UNREADABLE}" "the fleet (summed)"). NOT RE-SEEDED: the fixture is 256 MiB and T10 has already been judged on it"
    fi

    T49B_META=""
    for _ in $(seq 1 20); do
        T49B_META=$(find_cache_meta "t25.bin" | head -1)
        [[ -n "$T49B_META" ]] && break
        sleep 1
    done
    if [[ -n "$T49B_META" ]]; then
        pass "T49b: T25's 512 MiB single-part PUT is write-through cached (.meta present)"
    else
        fail "T49b: no .meta appeared for ${RUN_ID}/t25.bin within 20s — T25's PUT round-tripped byte-exact but was not write-through cached. $(wt_setup_note "$(wt_setup_verdict "${T25_WT_BEFORE:-UNREADABLE}" "${T25_WT_AFTER:-UNREADABLE}")" "${T25_WT_BEFORE:-UNREADABLE}" "${T25_WT_AFTER:-UNREADABLE}" "the fleet (summed)"). NOT RE-SEEDED: the fixture is 512 MiB and T25 has already been judged on it"
    fi
fi

