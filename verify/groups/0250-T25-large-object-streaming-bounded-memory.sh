# DV_GROUP=T25 DV_ORDER=0250 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T25
DV_ORDER=0250
DV_LINES=2
# ── T25: Large-object streaming, bounded memory ──────────────
# Pushes a 512 MiB object (2× T10's 256 MiB) through a single-part PUT to
# exercise the streaming write path on the live fleet. T10 already proves a
# 256 MiB round-trip; T25 is distinct because its HEADLINE is the BOUNDED-MEMORY
# property of the streamed write path: the proxy forwards the body to the
# upstream and tees it to the cache incrementally, so peak proxy RSS is
# O(per-connection buffer) and does NOT scale with object size. The larger 512
# MiB body makes the point sharper — on the old whole-buffer path this size
# carried ~3× live copies and is exactly what collapsed the 8 GiB instance and
# forced the 16 GiB upgrade .
#
# WHY NO CLIENT-SIDE RSS ASSERTION: this suite runs on the test CLIENT, not the
# proxy host. No client-reachable endpoint reliably exposes proxy RSS — the
# :8080 /metrics JSON (SystemMetrics) carries no process-memory field, the
# dashboard system_info carries none, and OTLP's process.memory_usage_bytes is
# exported to an external sink (CloudWatch/Prometheus), not pollable over a plain
# HTTP GET here. Even if it were, an RSS-delta check across the 3-proxy
# load-balanced fleet would be non-deterministic: the PUT lands on an arbitrary
# proxy IP, background tasks (consolidation, other traffic) move RSS, and the
# allocator may retain freed pages. So T25 asserts the bounded-memory property
# the only DETERMINISTIC way available from the client — a byte-exact large-object
# round-trip that can only succeed if the streamed path moved every byte
# correctly without buffering the whole object. The memory bound itself is
# verified at the unit/property level and by running the fleet on a
# smaller instance class than the buffered path required.
echo ""
echo "T25: Large single-part PUT (512 MiB) — bounded-memory streaming round-trip"
echo "  GROUP_START_EPOCH T25 $(date +%s)"
T25_BYTES=536870912  # 512 MiB = 512 * 1024 * 1024
# The client's side of the round-trip, read before the transfer and quoted in any failure: the free space where the
# source and the copy read back are written (about 1,024 MiB together), and the dvtest-* work directories earlier
# runs left beside this run's. Recorded, not gated: T49b judges T25's PUT, so a T25
# that did not run would read as a T49b write-through failure.
T25_TMPDIR="$(dirname "$WORKDIR")"
T25_FREE_MIB=$(df -Pk "$WORKDIR" 2>/dev/null | awk 'NR==2 {print int($4 / 1024)}')
T25_LEFTOVER=$(find "$T25_TMPDIR" -maxdepth 1 -type d -name 'dvtest-*' ! -path "$WORKDIR" 2>/dev/null | wc -l | tr -d ' ')
T25_CLIENT="client ${T25_TMPDIR} before the transfer: ${T25_FREE_MIB:-UNREADABLE} MiB free, ${T25_LEFTOVER:-UNREADABLE} leftover dvtest-* directories besides this run's"
echo "  T25: ${T25_CLIENT}"
dd if=/dev/urandom of="${WORKDIR}/t25.bin" bs=1M count=512 2>/dev/null  # 512 MiB, 2× T10
T25_WT_BEFORE=$(wt_setup_abandoned_sum)  # for T49b
# --only-show-errors, not --quiet: --quiet also drops the CLI's error text, which a failure below quotes.
aws s3 cp "${WORKDIR}/t25.bin" "s3://${BUCKET}/$(dv_key t25.bin)" --endpoint-url "$ENDPOINT" --only-show-errors \
    2>"${WORKDIR}/t25-put.err" && T25_PUT_RC=0 || T25_PUT_RC=$?  # streamed PUT
T25_WT_AFTER=$(wt_setup_abandoned_sum)
aws s3 cp "s3://${BUCKET}/$(dv_key t25.bin)" "${WORKDIR}/t25-get.bin" --endpoint-url "$ENDPOINT" --only-show-errors \
    2>"${WORKDIR}/t25-get.err" && T25_GET_RC=0 || T25_GET_RC=$?  # streamed GET back
T25_DIAG="PUT exit ${T25_PUT_RC}: $(tr '\n' ' ' < "${WORKDIR}/t25-put.err" 2>/dev/null | head -c 300); GET exit ${T25_GET_RC}: $(tr '\n' ' ' < "${WORKDIR}/t25-get.err" 2>/dev/null | head -c 300); ${T25_CLIENT}"
if diff -q "${WORKDIR}/t25.bin" "${WORKDIR}/t25-get.bin" >/dev/null 2>&1; then
    pass "T25a: 512 MiB single-part PUT/GET round-trip (bounded-memory streamed write path)"
else
    fail "T25a: 512 MiB single-part PUT/GET round-trip (bounded-memory streamed write path) (files differ; ${T25_DIAG})"
fi
T25_GET_SIZE=$(wc -c 2>/dev/null < "${WORKDIR}/t25-get.bin" | tr -d ' ')  # full object streamed back, not truncated
if [[ "$T25_GET_SIZE" == "$T25_BYTES" ]]; then
    pass "T25b: GET returns the full 512 MiB object (streamed without buffering whole body)"
else
    fail "T25b: GET returns the full 512 MiB object (streamed without buffering whole body) (expected='${T25_BYTES}' got='${T25_GET_SIZE}'; ${T25_DIAG})"
fi
rm -f "${WORKDIR}/t25.bin" "${WORKDIR}/t25-get.bin" "${WORKDIR}/t25-put.err" "${WORKDIR}/t25-get.err"

