# DV_GROUP=T1 DV_ORDER=0010 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T1
DV_ORDER=0010
DV_LINES=2
# ── T1: GET cache miss → hit ──────────────────────────────────────────────────
echo ""
echo "T1: GET cache miss → hit"
echo "  GROUP_START_EPOCH T1 $(date +%s)"
# T1's miss must be a miss: the key is this run's own copy of the seed object s3.seed_object (an object of at least 1 MiB
# that exists in s3.bucket before the run; ours is 100 MiB, which keeps T1b's miss well clear of a hit), made DIRECT
# (server-side). The shared seed stays cached between runs, so T1b timed two hits whenever an earlier run had warmed it.
# T2-T8, T13, T29b and T34 read the same copy, and every one of them reads NOT-RUN with T1_SEED_WHY's cause when the
# field is unset, the object is absent or the copy fails (a failed copy never falls back to reading the shared seed).
T1_KEY="$(dv_key "${DV_S3_SEED_OBJECT:-seed-object}")"
T1_SEED_WHY="$(dv_seed_absent seed_object)"
if [[ -z "$T1_SEED_WHY" ]] && ! T1_CP_ERR=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "s3://${BUCKET}/${DV_S3_SEED_OBJECT}" "s3://${BUCKET}/${T1_KEY}" \
    --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet 2>&1); then
    T1_SEED_WHY="the run-scoped copy of s3.seed_object ${DV_S3_SEED_OBJECT} could not be made direct: $(head -c 200 <<< "$T1_CP_ERR" | tr '\n' ' ')"
fi
if [[ -n "$T1_SEED_WHY" ]]; then
notrun "T1a: PRECONDITION MISSING: ${T1_SEED_WHY}"
notrun "T1b: PRECONDITION MISSING: ${T1_SEED_WHY}"
else
T1_START=$(date +%s%N)
aws s3 cp "s3://${BUCKET}/${T1_KEY}" "${RAMDISK}/t1-miss.bin" --endpoint-url "$ENDPOINT" --quiet
T1_MISS_MS=$(( ($(date +%s%N) - T1_START) / 1000000 ))

T1_START=$(date +%s%N)
aws s3 cp "s3://${BUCKET}/${T1_KEY}" "${RAMDISK}/t1-hit.bin" --endpoint-url "$ENDPOINT" --quiet
T1_HIT_MS=$(( ($(date +%s%N) - T1_START) / 1000000 ))

assert_file_eq "T1a: miss and hit produce identical bytes" "${RAMDISK}/t1-miss.bin" "${RAMDISK}/t1-hit.bin"
if (( T1_HIT_MS < T1_MISS_MS )); then pass "T1b: cache hit faster than miss (miss=${T1_MISS_MS}ms hit=${T1_HIT_MS}ms, key ${T1_KEY})"; else fail "T1b: cache hit not faster (miss=${T1_MISS_MS}ms hit=${T1_HIT_MS}ms, key ${T1_KEY})"; fi
rm -f "${RAMDISK}/t1-miss.bin" "${RAMDISK}/t1-hit.bin"
fi

