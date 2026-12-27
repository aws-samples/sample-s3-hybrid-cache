# DV_GROUP=T86 DV_ORDER=0800 DV_LINES=2 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T86
DV_ORDER=0800
DV_LINES=2
# >>> GROUP T86 (selectable alone: DV_ONLY_GROUP=T86; the selector near the top extracts exactly this block)
# ── T86: a mainline revalidation's outcome is counted: answered 304, and answered with new data ──
echo ""
echo "T86: the mainline revalidation's outcome counters: one answered 304, one that returns new data"
echo "  GROUP_START_EPOCH T86 $(date +%s)"
# PREDICATE. The two sites that count cache.ttl_revalidations_total, the mainline GET revalidations,
#   also count the outcome: cache.ttl_revalidations_304_total when S3 answers 304 (the cached entry is served) and
#   cache.ttl_revalidations_200_total when it answers with data (src/metrics.rs:432 and :436). Both are per-instance counters, so every
#   request is pinned to T86_PROXY with s3api get-object (botocore honours HTTP_PROXY and sends one unsplit request; T54's reasons).
# FIXTURE. A get_ttl:"0s" rule for this run's t86/ prefix (the catch-all keeps every other key on defaults), the hot-reload wait, a
#   1 MiB object seeded direct, GET #1 through the proxy (the fill), its .meta waited for, GET #2 (S3 answers 304, the body must be
#   v1), the object overwritten direct with other bytes, GET #3 (S3 answers 200, the body must be v2). ttl_revalidations_total must move
#   on GET #2 and on GET #3, which shows the revalidations happened, so an unmoved outcome counter is a counting defect; when the
#   total does not move the line reads APPARATUS (the rule did not load, or the request missed the pinned proxy).
# IDENTITY: each line also needs the other outcome counter unmoved on its GET and the two outcome deltas
#   adding up to the total's, so a build that moves both counters on one revalidation reads FAIL IDENTITY, not PASS.
# RED ON 3.0.7: both lines FAIL NOCOUNTER (the binary publishes neither field) after the total moved.
# FIXED LINE COUNT: two (T86a, T86b). TEARDOWN: the object's versions are deleted direct; the rules file is removed at the end of the group (cleanup() is the backstop).
# RUN ALONE: DV_ONLY_GROUP=T86 bash deployment-verification.sh --allow-destructive
T86_PROXY="${T86_PROXY:-${DV_P1}}"
T86_KEY="$(dv_key t86/obj.bin)"
T86_DIRECT="${DV_DIRECT_EP}"
# t86_cnt FIELD — cache.FIELD on the pinned proxy: a number, ABSENT (the binary does not publish it) or UNREADABLE.
t86_cnt() {
    curl -s --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T86_PROXY}")" 2>/dev/null | python3 -c '
import json, sys
try:
    c = json.load(sys.stdin)["cache"]
except Exception:
    print("UNREADABLE"); sys.exit(0)
v = c.get(sys.argv[1], "ABSENT")
print(v if (isinstance(v, int) and not isinstance(v, bool)) or v == "ABSENT" else "UNREADABLE")
' "$1" 2>/dev/null || echo UNREADABLE
}
t86_get() {  # t86_get OUTFILE — one GET of the key through the pinned proxy; prints its exit status
    HTTP_PROXY="$(dv_px "${T86_PROXY}")" NO_PROXY="169.254.169.254" aws s3api get-object --bucket "$BUCKET" --key "$T86_KEY" \
        --endpoint-url "$ENDPOINT" --no-cli-pager "$1" > /dev/null 2>&1 && echo 0 || echo $?
}
# t86_line ID WHAT FIELD BEFORE AFTER TOTAL_BEFORE TOTAL_AFTER BODY_OK OFF_FIELD OFF_BEFORE OFF_AFTER — one outcome line.
#   Identity: record_ttl_revalidation_outcome (src/metrics.rs:5354-5361) moves exactly one of
#   the two outcome counters for a 304/200/206 and neither otherwise, once per record_ttl_revalidation. So on each GET the other
#   outcome counter (OFF_FIELD) must not move, and the two outcome deltas must add up to the total's delta; a PASS needs both.
t86_line() {
    local id="$1" what="$2" f="$3" b="$4" a="$5" tb="$6" ta="$7" ok="$8" of="$9" ob="${10}" oa="${11}"
    if [[ "$ok" != yes ]]; then
        fail "${id}: WRONGBYTES: after the ${what} revalidation the body from ${T86_PROXY} does not match the version S3 holds (${ok}); ${f} ${b} -> ${a}, ttl_revalidations_total ${tb} -> ${ta}"
    elif ! [[ "$tb" =~ ^[0-9]+$ && "$ta" =~ ^[0-9]+$ ]]; then
        apparatus "${id}: cache.ttl_revalidations_total unreadable on ${T86_PROXY} (${tb} -> ${ta}); product verdict UNKNOWN"
    elif (( ta <= tb )); then
        apparatus "${id}: NOREVALIDATION: cache.ttl_revalidations_total on ${T86_PROXY} did not move on the ${what} GET (${tb} -> ${ta}): the get_ttl rule did not load or the request missed the pinned proxy, so ${f} says nothing; product verdict UNKNOWN"
    elif [[ "$b" == ABSENT || "$a" == ABSENT ]]; then
        fail "${id}: NOCOUNTER: a revalidation ${what} happened on ${T86_PROXY} (ttl_revalidations_total ${tb} -> ${ta}) but it publishes no cache.${f} (3.0.7 and earlier)"
    elif ! [[ "$b" =~ ^[0-9]+$ && "$a" =~ ^[0-9]+$ ]]; then
        apparatus "${id}: cache.${f} unreadable on ${T86_PROXY} (${b} -> ${a}); product verdict UNKNOWN"
    elif (( a > b )) && ! [[ "$ob" =~ ^[0-9]+$ && "$oa" =~ ^[0-9]+$ ]]; then
        apparatus "${id}: cache.${f} ${b} -> ${a} on ${T86_PROXY}, but cache.${of} is unreadable (${ob} -> ${oa}), so the identity cannot be checked; product verdict UNKNOWN"
    elif (( a > b )) && (( oa != ob || (a - b) + (oa - ob) != ta - tb )); then
        fail "${id}: IDENTITY: on the ${what} GET cache.${f} ${b} -> ${a} and cache.${of} ${ob} -> ${oa} against ttl_revalidations_total ${tb} -> ${ta} on ${T86_PROXY}: the other outcome counter must not move and the two deltas must add up to the total's"
    elif (( a > b )); then
        pass "${id}: a revalidation ${what} counted: cache.${f} ${b} -> ${a}, cache.${of} unmoved (${ob} -> ${oa}), ttl_revalidations_total ${tb} -> ${ta} on ${T86_PROXY}"
    else
        fail "${id}: a revalidation ${what} happened on ${T86_PROXY} (ttl_revalidations_total ${tb} -> ${ta}) but cache.${f} did not move (${b} -> ${a})"
    fi
}
if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-t86-probe-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-t86-probe-$$" 2>/dev/null || true
    notrun "T86a: PRECONDITION MISSING: ${CACHE_DIR} is not a writable mount on this test instance, so the get_ttl:0 rule cannot be placed"
    notrun "T86b: PRECONDITION MISSING: ${CACHE_DIR} is not a writable mount on this test instance, so the get_ttl:0 rule cannot be placed"
else
    rm -f "${CACHE_DIR}/.dvtest-t86-probe-$$" 2>/dev/null || true
    cat > "$CACHE_RULES_FILE" << T86RULES
{
  "rules": [
    { "pattern": "**/${RUN_ID}/t86/**", "get_ttl": "0s" },
    { "pattern": "**" }
  ]
}
T86RULES
    T21_RULES_WRITTEN=true   # cleanup() removes the file
    echo "  Wrote ${CACHE_RULES_FILE} (get_ttl:0 for ${RUN_ID}/t86/**); waiting ${STALENESS_WAIT:-65}s for the hot reload..."
    sleep "${STALENESS_WAIT:-65}"
    head -c 1048576 /dev/urandom > "${WORKDIR}/t86-v1.bin"
    head -c 1048576 /dev/urandom > "${WORKDIR}/t86-v2.bin"
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$T86_KEY" --body "${WORKDIR}/t86-v1.bin" \
        --endpoint-url "$T86_DIRECT" --region "${DV_S3_REGION}" --no-cli-pager > /dev/null 2>&1 || echo "  T86 setup: WARNING the direct seed PUT failed"
    T86_G1=$(t86_get "${WORKDIR}/t86-g1.bin")
    T86_META=""
    for _ in $(seq 1 24); do T86_META=$(dv_meta_seen "t86/obj.bin"); [[ -n "$T86_META" ]] && break; sleep 5; done
    if [[ -z "$T86_META" ]]; then
        apparatus "T86a: no .meta appeared for ${T86_KEY} within 120 s of the fill (GET #1 exit ${T86_G1}), so there is no cached entry to revalidate; product verdict UNKNOWN"
        apparatus "T86b: no .meta appeared for ${T86_KEY} within 120 s of the fill (GET #1 exit ${T86_G1}), so there is no cached entry to revalidate; product verdict UNKNOWN"
    else
        T86_A304=$(t86_cnt ttl_revalidations_304_total); T86_A200=$(t86_cnt ttl_revalidations_200_total); T86_AT=$(t86_cnt ttl_revalidations_total)
        T86_G2=$(t86_get "${WORKDIR}/t86-g2.bin")
        T86_B304=$(t86_cnt ttl_revalidations_304_total); T86_B200=$(t86_cnt ttl_revalidations_200_total); T86_BT=$(t86_cnt ttl_revalidations_total)
        if [[ "$T86_G2" == 0 ]] && cmp -s "${WORKDIR}/t86-g2.bin" "${WORKDIR}/t86-v1.bin"; then T86_OK2=yes; else T86_OK2="GET #2 exit ${T86_G2}, body differs from v1"; fi
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$T86_KEY" --body "${WORKDIR}/t86-v2.bin" \
            --endpoint-url "$T86_DIRECT" --region "${DV_S3_REGION}" --no-cli-pager > /dev/null 2>&1 || echo "  T86 setup: WARNING the direct overwrite failed"
        T86_G3=$(t86_get "${WORKDIR}/t86-g3.bin")
        T86_C304=$(t86_cnt ttl_revalidations_304_total); T86_C200=$(t86_cnt ttl_revalidations_200_total); T86_CT=$(t86_cnt ttl_revalidations_total)
        if [[ "$T86_G3" == 0 ]] && cmp -s "${WORKDIR}/t86-g3.bin" "${WORKDIR}/t86-v2.bin"; then T86_OK3=yes; else T86_OK3="GET #3 exit ${T86_G3}, body differs from v2"; fi
        echo "    T86 counters on ${T86_PROXY}: 304 ${T86_A304} -> ${T86_B304} -> ${T86_C304}; 200 ${T86_A200} -> ${T86_B200} -> ${T86_C200}; total ${T86_AT} -> ${T86_BT} -> ${T86_CT}"
        t86_line T86a "answered 304" ttl_revalidations_304_total "$T86_A304" "$T86_B304" "$T86_AT" "$T86_BT" "$T86_OK2" ttl_revalidations_200_total "$T86_A200" "$T86_B200"
        t86_line T86b "that returned new data" ttl_revalidations_200_total "$T86_B200" "$T86_C200" "$T86_BT" "$T86_CT" "$T86_OK3" ttl_revalidations_304_total "$T86_B304" "$T86_C304"
    fi
    # Remove the rules file at the end of the group, as T21, T35, T36, T38 and T45 do; cleanup() stays the backstop.
    dv_rules_reset T86 || true
    echo "    T86 teardown: $(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 - "$BUCKET" "${RUN_ID}/t86/" "$T86_DIRECT" 2>&1 <<'T86PURGE' | tail -1
import os, sys, boto3
b, pfx, ep = sys.argv[1:4]
c = boto3.client("s3", region_name=os.environ["DV_S3_REGION"], endpoint_url=ep)
n = 0
for page in c.get_paginator("list_object_versions").paginate(Bucket=b, Prefix=pfx):
    # run-scope: every version listed under pfx, argv 2, the run's own t86/ prefix under ${RUN_ID}
    objs = [{"Key": v["Key"], "VersionId": v["VersionId"]} for v in page.get("Versions", []) + page.get("DeleteMarkers", [])]
    if objs:
        # run-scope: the versions listed under the run's own prefix
        c.delete_objects(Bucket=b, Delete={"Objects": objs, "Quiet": True})
        n += len(objs)
print("purged %d version(s) and delete marker(s) under %s" % (n, pfx))
T86PURGE
)"
fi
# <<< GROUP T86
