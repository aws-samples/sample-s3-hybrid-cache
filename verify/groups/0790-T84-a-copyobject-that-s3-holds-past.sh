# DV_GROUP=T84 DV_ORDER=0790 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T84
DV_ORDER=0790
DV_LINES=2
DV_NEEDS=boto3
# >>> GROUP T84 (selectable alone: DV_ONLY_GROUP=T84; the selector near the top extracts exactly this block)
# ── T84: a CopyObject that S3 holds past botocore's read timeout completes through the pinned proxy ──
echo ""
echo "T84: a CopyObject S3 holds past botocore's 60 s read timeout completes through the pinned proxy"
echo "  GROUP_START_EPOCH T84 $(date +%s)"
# PREDICATE (3.0.8). S3 answers CopyObject with 200 OK early and then whitespace until the
#   copy is done; the result (or an error) follows in the body. Through 3.0.7 the proxy read the whole upstream response before it
#   answered, so the client received no byte until S3 finished, and botocore's default 60 s read timeout (--cli-read-timeout) ends a
#   longer copy in "Read timeout on endpoint URL" although S3 completed it. 3.0.8 forwards the head and the body as S3 sends them after
#   await_final_head for CompleteMultipartUpload, CopyObject and UploadPartCopy (src/signed_request_proxy.rs).
# FIXTURE. One CopyObject of s3.copy_seed_object (T84_SRC; ours is 5,368,709,120 bytes, the CopyObject maximum) to a run-scoped key, signed by the AWS
#   CLI with every default except AWS_MAX_ATTEMPTS=1 (one attempt: a red side is one timeout and one server-side copy), pinned to
#   T84_PROXY. A direct copy of that object took 99.4 s. The elapsed time is a precondition: a copy S3 finishes
#   in less than T84_MIN_HELD_S exercises nothing, and T84a then reads APPARATUS FASTCOPY, never a pass.
# THRESHOLD (T84_MIN_HELD_S, 80 s; an earlier version used 60 s). It bounds the elapsed time of a copy that SUCCEEDED, and decides only
#   between PASS and APPARATUS FASTCOPY; a read timeout is FAIL READTIMEOUT at any elapsed time. botocore's 60 s read timer
#   runs from the last byte received. On a broken 3.0.8 build that was the response head, about 16 s after
#   the request, so every broken run failed at 76 s; 3.0.7 sends no byte before the copy ends, so its timer
#   fires about 60 s after the request. A broken build therefore either times out or succeeds in under about 76 s.
#   A success under 80 s therefore cannot tell a broken build from a fixed one. At 60 s, a copy S3 finished in 60-75 s
#   passed on a broken build. Fixed builds measured 116, 124, 130 and 137 s.
# T84a: the client got the CopyObjectResult after at least T84_MIN_HELD_S (PASS), or the read timeout (FAIL READTIMEOUT). T84b: the destination,
#   read direct, has the source's length and the ETag the client received; NOT-RUN when the client received no result.
# RED ON 3.0.7: T84a FAIL READTIMEOUT; T84b NOT-RUN.
# FIXED LINE COUNT: two (T84a, T84b). TEARDOWN: every version and delete marker under the run's t84/ prefix is deleted direct.
# RUN ALONE: DV_ONLY_GROUP=T84 bash deployment-verification.sh
T84_PROXY="${T84_PROXY:-${DV_P1}}"
# The source exists before the run and is never written: T84a and T84b read NOT-RUN naming s3.copy_seed_object
# when it is unset or absent.
T84_SRC="${DV_S3_COPY_SEED_OBJECT}"
T84_WHY="$(dv_seed_absent copy_seed_object)"
T84_KEY="$(dv_key t84/copy.bin)"
T84_DIRECT="${DV_DIRECT_EP}"
T84_MIN_HELD_S=80  # see THRESHOLD above
t84_purge() {
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 - "$BUCKET" "${RUN_ID}/t84/" "$T84_DIRECT" 2>&1 <<'T84PURGE' | tail -1
import os, sys, boto3
b, pfx, ep = sys.argv[1:4]
c = boto3.client("s3", region_name=os.environ["DV_S3_REGION"], endpoint_url=ep)
n = 0
for page in c.get_paginator("list_object_versions").paginate(Bucket=b, Prefix=pfx):
    # run-scope: every version listed under pfx, argv 2, the run's own t84/ prefix under ${RUN_ID}
    objs = [{"Key": v["Key"], "VersionId": v["VersionId"]} for v in page.get("Versions", []) + page.get("DeleteMarkers", [])]
    if objs:
        # run-scope: the versions listed under the run's own prefix
        c.delete_objects(Bucket=b, Delete={"Objects": objs, "Quiet": True})
        n += len(objs)
print("purged %d version(s) and delete marker(s) under %s" % (n, pfx))
T84PURGE
}
if [[ -n "$T84_WHY" ]]; then
notrun "T84a: PRECONDITION MISSING: ${T84_WHY}"
notrun "T84b: PRECONDITION MISSING: ${T84_WHY}"
else
T84_T0=$(date +%s%N)
T84_OUT=$(AWS_MAX_ATTEMPTS=1 HTTP_PROXY="$(dv_px "${T84_PROXY}")" NO_PROXY="169.254.169.254" \
    aws s3api copy-object --bucket "$BUCKET" --key "$T84_KEY" --copy-source "${BUCKET}/${DV_S3_COPY_SEED_OBJECT}" \
    --endpoint-url "$ENDPOINT" --query 'CopyObjectResult.ETag' --output text --no-cli-pager 2>"${WORKDIR}/t84.err") && T84_RC=0 || T84_RC=$?
T84_S=$(( ($(date +%s%N) - T84_T0) / 1000000000 ))
T84_ERR=$(tr '\n' ' ' < "${WORKDIR}/t84.err" 2>/dev/null | head -c 300)
if (( T84_RC == 0 )) && [[ "$T84_OUT" == \"*\" ]]; then
    if (( T84_S >= T84_MIN_HELD_S )); then
        pass "T84a: a CopyObject of ${T84_SRC} that S3 held for ${T84_S} s, past botocore's 60 s read timeout, completed through ${T84_PROXY} with ETag ${T84_OUT}"
    else
        apparatus "T84a: FASTCOPY: S3 finished the copy of ${T84_SRC} in ${T84_S} s, under ${T84_MIN_HELD_S} s, which a build that holds the 200 until the copy ends also meets (its 60 s read timer starts at the response head), so a held 200 was not exercised; the product verdict is UNKNOWN"
    fi
elif [[ "$T84_ERR" == *"Read timeout"* ]]; then
    fail "T84a: READTIMEOUT: the CopyObject of ${T84_SRC} through ${T84_PROXY} ended in the client's 60 s read timeout after ${T84_S} s: no byte of S3's 200 reached the client before the copy finished; stderr: ${T84_ERR}"
else
    fail "T84a: the CopyObject of ${T84_SRC} through ${T84_PROXY} exited ${T84_RC} after ${T84_S} s with no result: ${T84_ERR}"
fi
if (( T84_RC == 0 )) && [[ "$T84_OUT" == \"*\" ]]; then
    read -r T84_SLEN _ <<< "$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$BUCKET" --key "$DV_S3_COPY_SEED_OBJECT" --endpoint-url "$T84_DIRECT" \
        --region "${DV_S3_REGION}" --query '[ContentLength, ETag]' --output text --no-cli-pager 2>/dev/null || echo "UNREADABLE UNREADABLE")"
    read -r T84_DLEN T84_DETAG <<< "$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$BUCKET" --key "$T84_KEY" --endpoint-url "$T84_DIRECT" \
        --region "${DV_S3_REGION}" --query '[ContentLength, ETag]' --output text --no-cli-pager 2>/dev/null || echo "UNREADABLE UNREADABLE")"
    if ! [[ "$T84_SLEN" =~ ^[0-9]+$ && "$T84_DLEN" =~ ^[0-9]+$ ]]; then
        apparatus "T84b: a direct HEAD of the source or the destination failed (source length '${T84_SLEN}', destination length '${T84_DLEN}'); product verdict UNKNOWN"
    elif [[ "$T84_DLEN" == "$T84_SLEN" && "$T84_DETAG" == "$T84_OUT" ]]; then
        pass "T84b: the destination read direct is ${T84_DLEN} bytes, the source's length, with the ETag the client received (${T84_OUT})"
    else
        fail "T84b: the destination read direct is ${T84_DLEN} bytes with ETag ${T84_DETAG}; the source is ${T84_SLEN} bytes and the client received ETag ${T84_OUT}"
    fi
else
    notrun "T84b: skipped, no CopyObjectResult reached the client (T84a), so there is no result to compare with the destination"
fi
# S3 completes a copy whose client timed out, so on that path the destination appears later; wait for it (bound 300 s) before
# the purge, or the purge runs first and the copy is left behind (a red run has left one).
if ! (( T84_RC == 0 )); then
    for _ in $(seq 1 60); do
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$BUCKET" --key "$T84_KEY" --endpoint-url "$T84_DIRECT" \
            --region "${DV_S3_REGION}" --no-cli-pager > /dev/null 2>&1 && break
        sleep 5
    done
fi
fi
echo "    T84 teardown: $(t84_purge)"
# <<< GROUP T84
