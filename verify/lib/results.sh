# ── Summary ───────────────────────────────────────────────────────────────────
# >>> RESULTS PRINTER (a test harness sources exactly this block)
# "P passed, F failed" leads the line so greps written for the two-figure form
# still match; F there is FAIL alone. Exit code is FAIL + APPARATUS (+ NOT-RUN
# under STRICT_PRECONDITIONS=1), capped at 255 because a shell exit status is
# taken modulo 256 and 256 failures must not read as success.
# Cleanup runs first, so its output is in the log, then the Leftovers line (not an outcome line; lib/runscope.sh).
# Under STRICT_PRECONDITIONS=1 (--strict) a non-zero leftover count makes the exit code at least 1; a delete-guard
# refusal does so always.
# Every proxy's run counters (lib/metrics.sh dv_counters_snapshot), read before T46 by the loader, or here when no T46 ran:
# read before the cleanup, which removes the restart readings kept in WORKDIR; printed after it.
if declare -F dv_counters_snapshot >/dev/null; then dv_counters_snapshot "at the end of the run (no T46 ran)"; fi
dv_cleanup
if declare -F dv_counters_snapshot >/dev/null; then echo "$DV_COUNTERS_BLOCK"; fi
dv_leftovers
OUTCOME_LINES=$((PASS + FAIL + XFAIL + NOTRUN + APPARATUS))
echo ""
echo "========================================"
echo "Results: ${PASS} passed, ${FAIL} failed, ${XFAIL} expected-fail, ${NOTRUN} not-run, ${APPARATUS} apparatus (${OUTCOME_LINES} lines)"
echo "========================================"
SUITE_EXIT=$((FAIL + APPARATUS))
if [[ "$STRICT_PRECONDITIONS" == "1" ]]; then
    SUITE_EXIT=$((SUITE_EXIT + NOTRUN))
fi
if [[ "$STRICT_PRECONDITIONS" == "1" ]] && (( DV_LEFTOVER_N > 0 && SUITE_EXIT == 0 )); then
    SUITE_EXIT=1
fi
# A delete-guard refusal (an out-of-scope key, or a cache_rules.json restore that failed), or a cache_rules.json that the
# end-of-run check finds changed (lib/runscope.sh dv_rules_check), makes the exit code at least 1
# with or without --strict: it is a defect in the suite, not lag in S3's listing, and what it names may be outside the run scope.
if (( ${DV_REFUSED_N:-0} > 0 && SUITE_EXIT == 0 )); then
    SUITE_EXIT=1
fi
if (( SUITE_EXIT > 255 )); then
    SUITE_EXIT=255
fi
exit "$SUITE_EXIT"
# <<< RESULTS PRINTER
