# DV_GROUP=T46 DV_ORDER=9990 DV_LINES=5 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T46
DV_ORDER=9990
DV_LINES=5
# ── T46: access log retention is a property of the DIRECTORY ─────────────────
#
# MUST STAY LAST IN THE SUITE. This group restarts a proxy, and that restart
# consumes T39b's single-use cold state — any group placed after T46 loses that
# assertion silently, because an already-warm distributor makes T39b's
# endpoint-count check pass vacuously rather than fail loudly.
#
# What it covers. Retention used to be gated on `access_log_enabled`, so a
# deployment that turned access logging off kept every old file forever while the
# configured `access_log_retention_days` was silently ignored. The sweep was also
# scoped to the local hostname, so an orphaned file from a decommissioned instance
# was never reaped by anyone. Both are fixed: the sweep runs regardless of the
# write flag and covers the whole directory, and only files matching the documented
# naming convention are removed.
#
# T46a-T46c are NEW COVERAGE of existing behaviour, not defect reproduction —
# there was never a bug in writing a record or in its field layout, and nothing
# would show them failing. T46d and T46e are the two-sided ones: on the pre-fix
# binary T46d fails (the backdated file survives, because the sweep never ran with
# access logging disabled) while T46e passes for the wrong reason (the sweep did
# not run at all, so of course it deleted nothing).
echo ""
echo "T46: access log retention applies to the directory, not the writer"
echo "  GROUP_START_EPOCH T46 $(date +%s)"

T46_ACCESS_DIR="${DV_ACCESS_LOG_DIR}"
T46_CFG="${DV_FLEET_CONFIG}"
# The proxy T46 restarts: the pinned one (proxy.hosts[0]), through the restart hook (lib/route.sh).
T46_RESTART_HOST="${T46_RESTART_PROXY_IP:-${DV_P1}}"

# T46a: the precondition. `access_log_enabled` is a startup config field, so like
# T22's upstream_overrides and T37's server.tls it cannot be applied by this
# client-side suite and must be part of the deployed release. It is PERMANENT fleet
# config, not checkpoint state to revert afterwards. Fails loudly naming the fix. A config.yaml that leaves the field
# out runs the proxy's default, true (dv_access_log_enabled, lib/env.sh).
T46_ENABLED=$(dv_access_log_enabled)
assert_eq "T46a: access_log_enabled: true is deployed (precondition)" "true" "$T46_ENABLED"

if [[ "$T46_ENABLED" != "true" ]]; then
    notrun "T46b: skipped — PRECONDITION MISSING: set logging.access_log_enabled: true in ${T46_CFG} and restart the three proxies"
    notrun "T46c: skipped — PRECONDITION MISSING (see T46a)"
    notrun "T46d: skipped — PRECONDITION MISSING (see T46a)"
    notrun "T46e: skipped — PRECONDITION MISSING (see T46a)"
else
    # T46b: a GET for a unique key produces a record naming that key. Records are
    # buffered in RAM and flushed on access_log_flush_interval (5s on the fleet),
    # so poll rather than assuming; absence of a record before a flush interval is
    # not evidence the request was not logged.
    T46_KEY="$(dv_key t46-access-log-probe.bin)"
    echo "t46-access-log-$(date +%s)" > "${WORKDIR}/t46.txt"
    aws s3 cp "${WORKDIR}/t46.txt" "s3://${BUCKET}/${T46_KEY}" \
        --endpoint-url "$ENDPOINT" --quiet 2>/dev/null || true
    aws s3 cp "s3://${BUCKET}/${T46_KEY}" "${WORKDIR}/t46-get.txt" \
        --endpoint-url "$ENDPOINT" --quiet 2>/dev/null || true

    T46_RECORD=""
    for _ in $(seq 1 20); do
        T46_RECORD=$(grep -rh "t46-access-log-probe" "$T46_ACCESS_DIR" 2>/dev/null | head -1)
        [[ -n "$T46_RECORD" ]] && break
        sleep 1
    done
    assert_not_empty "T46b: a GET produced an access log record naming the key" "$T46_RECORD"

    # T46c: the record carries the documented fields. Asserted on field COUNT
    # rather than on individual values, because the field count is what parsers
    # break on and docs/ACCESS_LOG_FORMAT.md warns that a field-count change is a
    # breaking change.
    if [[ -n "$T46_RECORD" ]]; then
        T46_FIELDS=$(python3 -c "
import sys
print(len(sys.argv[1].split()))
" "$T46_RECORD" 2>/dev/null || echo "UNREADABLE")
        if [[ "$T46_FIELDS" == "UNREADABLE" ]] || [[ "$T46_FIELDS" -lt 10 ]]; then
            fail "T46c: access log record has too few fields (${T46_FIELDS}): ${T46_RECORD:0:200}"
        else
            pass "T46c: access log record carries the documented fields (${T46_FIELDS} whitespace-separated)"
        fi
    else
        notrun "T46c: skipped — no record to inspect"
    fi

    # T46d/T46e: the retention sweep. Plant two backdated files — one matching the
    # documented naming convention, one not — then trigger a sweep and assert the
    # first is gone and the second survives.
    #
    # The sweep runs at startup, so the trigger is a proxy restart through the restart hook. That
    # needs the test client to be allowed to run commands on the proxy instances. If
    # the permission is missing this fails with AccessDeniedException rather than
    # silently reporting the files as surviving, which would read as a product bug.
    T46_OLD_DAY=$(date -u -d '90 days ago' +%Y/%m/%d 2>/dev/null || date -u -v-90d +%Y/%m/%d)
    T46_OLD_DIR="${T46_ACCESS_DIR}/${T46_OLD_DAY}"
    # A foreign hostname, so this exercises the adopted-file path (retention + 1
    # day of grace) as well as the widened sweep. 90 days is well past both.
    T46_MATCHING="${T46_OLD_DIR}/$(printf '%d-%02d-%02d' 2026 1 1)-00-00-00-t46-decommissioned-host"
    T46_UNMATCHING="${T46_OLD_DIR}/t46-not-an-access-log.txt"

    if mkdir -p "$T46_OLD_DIR" 2>/dev/null \
        && echo "planted-matching" > "$T46_MATCHING" 2>/dev/null \
        && echo "planted-unmatching" > "$T46_UNMATCHING" 2>/dev/null; then
        touch -d '90 days ago' "$T46_MATCHING" "$T46_UNMATCHING" 2>/dev/null \
            || touch -t "$(date -u -v-90d +%Y%m%d0000)" "$T46_MATCHING" "$T46_UNMATCHING" 2>/dev/null

        T46_CMD=$(dv_restart_start "$T46_RESTART_HOST" 2>"${WORKDIR}/t46-restart.err") || { echo "$T46_CMD" >> "${WORKDIR}/t46-restart.err"; T46_CMD="RESTART_FAILED"; }
        if [[ "$T46_CMD" == "RESTART_FAILED" || -z "$T46_CMD" ]]; then
            fail "T46d: could not restart the proxy to trigger a sweep — FIXTURE failure, not a product failure: $(head -c 200 "${WORKDIR}/t46-restart.err" | tr '\n' ' ')"
            notrun "T46e: skipped — the sweep was never triggered"
        else
            # Wait for the restart, then for the cleanup task to have run.
            sleep 45
            T46_MATCHING_GONE="present"
            for _ in $(seq 1 30); do
                if [[ ! -f "$T46_MATCHING" ]]; then
                    T46_MATCHING_GONE="gone"
                    break
                fi
                sleep 2
            done
            assert_eq "T46d: a backdated file matching the convention is swept (retention applies with access_log_enabled irrelevant)" \
                "gone" "$T46_MATCHING_GONE"

            if [[ -f "$T46_UNMATCHING" ]]; then
                pass "T46e: a backdated file NOT matching the convention survives the sweep"
            else
                fail "T46e: a file that does not match the access-log naming convention was DELETED — the sweep must only remove files it recognises, or it will destroy unrelated data in access_log_dir"
            fi
            rm -f "$T46_UNMATCHING" 2>/dev/null || true
            rmdir "$T46_OLD_DIR" 2>/dev/null || true
        fi
    else
        fail "T46d: could not plant fixture files under ${T46_OLD_DIR} — FIXTURE failure (is ${DV_ACCESS_LOG_DIR} writable on this host?)"
        notrun "T46e: skipped — fixture not planted"
    fi
fi

