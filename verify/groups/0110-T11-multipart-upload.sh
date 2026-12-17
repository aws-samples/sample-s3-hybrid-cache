# DV_GROUP=T11 DV_ORDER=0110 DV_LINES=14 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T11
DV_ORDER=0110
DV_LINES=14
# ── T11: Multipart upload ─────────────────────────────────────────────────────
echo ""
echo "T11: Multipart upload (2 × 5 MiB parts)"
echo "  GROUP_START_EPOCH T11 $(date +%s)"
dd if=/dev/urandom of="${WORKDIR}/t11-p1.bin" bs=1M count=5 2>/dev/null
dd if=/dev/urandom of="${WORKDIR}/t11-p2.bin" bs=1M count=5 2>/dev/null
cat "${WORKDIR}/t11-p1.bin" "${WORKDIR}/t11-p2.bin" > "${WORKDIR}/t11-expected.bin"

T11_UPLOAD_ID=$(aws s3api create-multipart-upload \
    --bucket "$BUCKET" --key "$(dv_key t11.bin)" \
    --endpoint-url "$ENDPOINT" --query UploadId --output text 2>/dev/null || echo "FAILED")

if [[ "$T11_UPLOAD_ID" == "FAILED" || -z "$T11_UPLOAD_ID" ]]; then
    fail "T11: create-multipart-upload failed"
else
    T11_ETAG1=$(aws s3api upload-part \
        --bucket "$BUCKET" --key "$(dv_key t11.bin)" \
        --part-number 1 --upload-id "$T11_UPLOAD_ID" \
        --body "${WORKDIR}/t11-p1.bin" \
        --endpoint-url "$ENDPOINT" --query ETag --output text 2>/dev/null || echo "FAILED")

    T11_ETAG2=$(aws s3api upload-part \
        --bucket "$BUCKET" --key "$(dv_key t11.bin)" \
        --part-number 2 --upload-id "$T11_UPLOAD_ID" \
        --body "${WORKDIR}/t11-p2.bin" \
        --endpoint-url "$ENDPOINT" --query ETag --output text 2>/dev/null || echo "FAILED")

    if [[ "$T11_ETAG1" == "FAILED" || "$T11_ETAG2" == "FAILED" ]]; then
        fail "T11: upload-part failed"
        aws s3api abort-multipart-upload --bucket "$BUCKET" --key "$(dv_key t11.bin)" \
            --upload-id "$T11_UPLOAD_ID" --endpoint-url "$ENDPOINT" 2>/dev/null || true
    else
        T11_PARTS=$(python3 -c "import json,sys; print(json.dumps({'Parts':[{'PartNumber':1,'ETag':sys.argv[1]},{'PartNumber':2,'ETag':sys.argv[2]}]}))" "$T11_ETAG1" "$T11_ETAG2")
        T11_COMPLETE=$(aws s3api complete-multipart-upload \
            --bucket "$BUCKET" --key "$(dv_key t11.bin)" \
            --upload-id "$T11_UPLOAD_ID" \
            --multipart-upload "$T11_PARTS" \
            --endpoint-url "$ENDPOINT" 2>&1 || echo "COMPLETE_FAILED")

        if echo "$T11_COMPLETE" | grep -q "COMPLETE_FAILED\|Error\|error"; then
            fail "T11: complete-multipart-upload failed: $(echo $T11_COMPLETE | head -c 200)"
        else
            aws s3 cp "s3://${BUCKET}/$(dv_key t11.bin)" "${WORKDIR}/t11-get.bin" \
                --endpoint-url "$ENDPOINT" --quiet 2>/dev/null || true
            # Verify size: S3 assembles parts byte-for-byte, so size must equal sum of parts
            T11_EXPECTED_SIZE=$(wc -c < "${WORKDIR}/t11-expected.bin")
            T11_ACTUAL_SIZE=$(wc -c < "${WORKDIR}/t11-get.bin" 2>/dev/null || echo 0)
            assert_eq "T11: multipart upload GET returns correct size (10 MiB)" \
                "$T11_EXPECTED_SIZE" "$T11_ACTUAL_SIZE"
            # Also verify bytes match
            if [[ "$T11_EXPECTED_SIZE" == "$T11_ACTUAL_SIZE" ]]; then
                assert_file_eq "T11b: multipart upload bytes match" \
                    "${WORKDIR}/t11-expected.bin" "${WORKDIR}/t11-get.bin"
            fi
        fi
    fi
fi

# ── T11c-T11h: multipart write-through caching, at a part count that catches it ─
#
# WHY THIS IS A SECOND LEG RATHER THAN THE 2-PART LEG WITH A BIGGER NUMBER.
# Two independent reasons, and the first is why this defect survived the life of
# the feature.
#
# Part COUNT alone does not catch it. S3 assembles the object correctly whatever
# the proxy cached, so the GET above is byte-exact at 2 parts or at 2,000 —
# T11/T11b stay green with the cache having stored nothing. The assertion that
# was missing was never the part count, it was that the object got cached AT
# ALL. T11e below is that assertion.
#
# The race also needs CONCURRENT parts and a prompt Complete. The per-part cache
# task is fire-and-forget and deliberately lags the client's response, so
# sequential `s3api upload-part` calls give each task time to finish before the
# next request arrives and the lag Complete races against never builds. This leg
# therefore drives `aws s3 cp` at the CLI's default concurrency of 10 with the
# chunk size forced to the 5 MiB minimum — the exact shape that measured 8 of 10
# part-records failing, with Complete arriving 147 ms after the first part was
# recorded. The 2-part explicit-API leg above is left untouched so
# create/upload-part/complete coverage is not lost.
#
# The CLI transfer settings live in a config FILE rather than the environment, so
# they are scoped to this one invocation via AWS_CONFIG_FILE. Setting them with
# `aws configure set` (as the standalone probe does) would mutate the test
# client's shared config and silently re-chunk every later group's uploads.
echo ""
echo "T11c-T11h: multipart write-through caching (10 × 5 MiB parts, concurrent)"
# bracket the whole 10-part seed. FLEET SUM — the parts go to $ENDPOINT
# and are DNS-distributed. NO RE-SEED: T11c's part-scoped HEAD must be the
# FIRST HEAD for its key, so a second key would either repeat the HEAD (and
# then it is not first for the re-seeded key either, because the re-seed's
# own PUT precedes it) or drop it, destroying the experiment.
T11C_WT_BEFORE=$(wt_setup_abandoned_sum)
T11C_KEY="$(dv_key t11-mpu10.bin)"
T11C_SRC="${WORKDIR}/t11-mpu10.bin"
T11C_GET="${WORKDIR}/t11-mpu10-get.bin"
T11C_GET2="${WORKDIR}/t11-mpu10-get2.bin"
T11C_CFG="${WORKDIR}/t11-aws-config"
dd if=/dev/urandom of="$T11C_SRC" bs=1M count=50 2>/dev/null
T11C_SIZE=$(wc -c < "$T11C_SRC")

cat > "$T11C_CFG" <<T11CFG
[default]
region = ${DV_S3_REGION}
s3 =
    multipart_threshold = 5MB
    multipart_chunksize = 5MB
T11CFG

AWS_CONFIG_FILE="$T11C_CFG" aws s3 cp "$T11C_SRC" "s3://${BUCKET}/${T11C_KEY}" \
    --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null || true

# T11c: the upload really WAS a 10-part multipart. Asserted rather than assumed,
# so a future CLI default that stopped chunking here cannot quietly turn the
# whole leg into a single-part PUT test with every assertion still green — the
# same way T44g guards Mountpoint's addressing.
# NOT metric_sentinel, and this is the one reader in the file where it would be
# WRONG: `--output text` prints the literal `None` for a single-part object, which
# is a GENUINE answer here (the fixture stopped chunking) and the exact reading this
# assertion exists to catch. metric_sentinel maps `None` to UNREADABLE, so it would
# convert the real defect into an apparatus verdict. Only a non-zero CLI exit is
# apparatus, so that is what is guarded — the old `|| echo "0"` reported a failed
# HEAD as "the upload was not multipart", a fixture accusation for a call that never
# landed. One line in either arm, as the single assert_eq it replaces.
# An origin that answers a part-scoped HEAD as a plain one (s3.origin_lacks lists part_head) reports no PartsCount
# through the proxy either, so there the part count is read from a direct HEAD's multipart ETag (dv_etag_parts).
T11_NO_PART_HEAD=0
dv_part_head_absent && T11_NO_PART_HEAD=1
T11_PART_HEAD_WHY="ORIGIN CAPABILITY ABSENT: s3.origin_lacks in ${DV_CONFIG_PATH} lists part_head, so the origin answers a HEAD with partNumber as a plain HEAD and its answer, which the proxy forwards, says nothing about the proxy"
if (( T11_NO_PART_HEAD )); then
    # A failed HEAD is apparatus here too: it must reach the guard below as UNREADABLE, not as dv_etag_parts' "none".
    T11C_ETAG=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$BUCKET" --key "$T11C_KEY" \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --query 'ETag' --output text 2>/dev/null) || T11C_ETAG=UNREADABLE
    if [[ -z "$T11C_ETAG" || "$T11C_ETAG" == "UNREADABLE" ]]; then
        T11C_PARTS=UNREADABLE
    else
        T11C_PARTS=$(dv_etag_parts "$T11C_ETAG")
    fi
    T11C_HEAD_HOW="the direct head-object call against ${DV_DIRECT_EP} did not complete, so the multipart ETag was NOT read and its part count is NOT 0"
else
    T11C_PARTS=$(aws s3api head-object --bucket "$BUCKET" --key "$T11C_KEY" \
        --part-number 1 --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" \
        --query 'PartsCount' --output text 2>/dev/null || echo UNREADABLE)
    T11C_HEAD_HOW="the part-scoped head-object call against ${ENDPOINT} did not complete, so PartsCount was NOT read and is NOT 0"
fi
if [[ -z "$T11C_PARTS" || "$T11C_PARTS" == "UNREADABLE" ]]; then
    apparatus "T11c: HEAD UNREADABLE — ${T11C_HEAD_HOW}. APPARATUS failure, NOT a fixture verdict: whether the upload was a 10-part multipart is UNKNOWN, and T11d/T11e below are therefore unattributable too."
else
    assert_eq "T11c: upload was multipart with 10 parts (fixture precondition$( (( T11_NO_PART_HEAD )) && echo ", $(dv_direct_parts_how)"))" "10" "$T11C_PARTS"
fi

# T11d/T11e: THE assertions this leg exists for, and they are checked BEFORE any
# download.
#
# ORDERING IS LOAD-BEARING. "A .meta appeared" does NOT mean write-through cached
# the object: a GET populates the cache too, so reading the object first and then
# looking for a .meta cannot tell the two producers apart and reports
# write-through as working when it did nothing. This was measured — after a
# 10-part upload with no download, the cache held NO .meta and ZERO range files,
# yet a .meta appeared as soon as anything read the object. An earlier version of
# this group downloaded first and would have passed on that read-path entry.
#
# The two producers are distinguishable by signature:
#   write-through (multipart finalization): parts_count = N, N ranges
#   read path (a GET filling the cache):    parts_count = null, 1 range
# so T11e asserts on parts_count rather than on the file's mere existence.
T11C_WT_AFTER=$(wt_setup_abandoned_sum)
T11C_META=""
T11C_CV="$(dv_cache_volume_why)"
T11C_POLLS=60; [[ -n "$T11C_CV" ]] && T11C_POLLS=0
for _ in $(seq 1 "$T11C_POLLS"); do
    T11C_META=$(find_cache_meta "t11-mpu10.bin" | head -1)
    [[ -n "$T11C_META" ]] && break
    sleep 0.5
done
if [[ -n "$T11C_CV" ]]; then
    notrun "T11d: ${T11C_CV}, so whether the 10-part upload was cached before any read cannot be read"
elif [[ -n "$T11C_META" ]]; then
    pass "T11d: 10-part multipart upload was cached before any read (.meta present)"
else
    fail "T11d: 10-part multipart upload was NOT cached before any read — no .meta for ${T11C_KEY}. $(wt_setup_note "$(wt_setup_verdict "$T11C_WT_BEFORE" "$T11C_WT_AFTER")" "$T11C_WT_BEFORE" "$T11C_WT_AFTER" "the fleet (summed)"). NOT RE-SEEDED: the part-scoped HEAD must be the first HEAD for its key, which a re-seed cannot preserve"
fi

if [[ -n "$T11C_META" ]]; then
    # parts_count is set only by multipart finalization, so this is what
    # separates a genuine write-through entry from a read-path one.
    T11C_PC=$(python3 -c "
import json
try:
    m = json.load(open('$T11C_META'))
    print(m.get('object_metadata',{}).get('parts_count') or 0)
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo "UNREADABLE")
    assert_eq "T11e: cached entry is a write-through multipart entry (parts_count=10)" \
        "10" "$T11C_PC"

    # The cached object must describe the WHOLE object. Offsets and
    # content_length are derived by summing the tracker's part sizes and are
    # never checked against S3, so a tracker holding a subset produces
    # self-consistent metadata for a SHORTER object. This is the truncation
    # signature.
    T11C_CACHED_LEN=$(python3 -c "
import json
try:
    m = json.load(open('$T11C_META'))
    print(m.get('object_metadata',{}).get('content_length','UNREADABLE'))
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo "UNREADABLE")
    assert_eq "T11f: cached content_length is the full object, not a subset sum" \
        "$T11C_SIZE" "$T11C_CACHED_LEN"
else
    notrun "T11e: ${T11C_CV:+${T11C_CV}; }skipped — no .meta to classify"
    notrun "T11f: ${T11C_CV:+${T11C_CV}; }skipped — no .meta to read a content_length from"
fi

# T11g/T11h: byte-exactness, first read then warm re-read.
#
# THE DOWNLOAD'S EXIT STATUS AND STDERR ARE CAPTURED, NOT DISCARDED. This matters
# more than it looks. The usual `--quiet 2>/dev/null || true` idiom makes a
# download that FAILED indistinguishable from one that returned corrupt bytes:
# both leave a missing or partial file, and `cmp` then reports "files differ" for
# either. The first version of this group did exactly that, and its two failures
# were written up as data corruption without the evidence to support that reading.
# A failed transfer and a mis-assembled object need completely different
# investigations, so the diagnostic must separate them.
t11_download() {
    local dest="$1" label="$2"
    local rc=0
    aws s3 cp "s3://${BUCKET}/${T11C_KEY}" "$dest" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet \
        2>"${WORKDIR}/t11-${label}.err" || rc=$?
    echo "$rc"
}
t11_verdict() {
    local dest="$1" label="$2" rc="$3" name="$4" desc="$5"
    local got_size err
    got_size=$(wc -c < "$dest" 2>/dev/null || echo 0)
    err=$(head -c 200 "${WORKDIR}/t11-${label}.err" 2>/dev/null | tr '\n' ' ')
    if [[ "$rc" == "0" ]] && cmp -s "$T11C_SRC" "$dest"; then
        pass "${name}: ${desc}"
    elif [[ "$rc" != "0" ]]; then
        # Transfer failure, NOT a data-correctness finding.
        fail "${name}: download itself FAILED rc=${rc} (got ${got_size} of ${T11C_SIZE} bytes) — a transfer failure, not corruption: ${err}"
    elif [[ "$got_size" != "$T11C_SIZE" ]]; then
        fail "${name}: TRUNCATED — got ${got_size} of ${T11C_SIZE} bytes (download reported success): ${err}"
    else
        fail "${name}: MIS-ASSEMBLED — right length, wrong bytes; $(cmp "$T11C_SRC" "$dest" 2>&1 | head -1)"
    fi
}

T11C_RC=$(t11_download "$T11C_GET" "get1")
t11_verdict "$T11C_GET" "get1" "$T11C_RC" "T11g" "10-part multipart GET round-trips byte-exact"

T11C_RC2=$(t11_download "$T11C_GET2" "get2")
t11_verdict "$T11C_GET2" "get2" "$T11C_RC2" "T11h" "re-read through the warm cache is byte-exact"

# ── T11i-T11n: a part-scoped HEAD must not poison the whole-object entry ──────
#
# The three-way control that isolated a silent data-truncation defect present in
# every release up to 2.5.0. One `HEAD ?partNumber=N`
# was enough: it was handled as a plain HeadObject, filed under the whole-object
# key (the cache key drops the query string), and its PART-scoped content-length
# was then replayed to every later HEAD. A client that sizes an object from HEAD
# before reading — which the AWS CLI's CRT transfer client does, and CRT is the
# configured client on this host — read exactly that many bytes and considered the
# transfer complete. HTTP 200, rc=0, no way for the client to tell.
#
# Measured on the fleet at 2.5.0: 5,242,880 bytes returned for a 52,428,800-byte
# object, deterministic, 10/10.
#
# ORDER IS THE EXPERIMENT, and this is not obvious from the code. The part-scoped
# HEAD must be the FIRST HEAD for its key. A plain HEAD first creates a clean
# entry which MASKS the poisoning — and the part-scoped HEAD is then answered FROM
# that entry, returning the object's length with no PartsCount, which is the
# second defect rather than the absence of the first. Each mode therefore gets its
# own key. Getting this wrong cost a run to learn.
#
# WHY THREE MODES rather than just the part-HEAD one: without the two controls, a
# failing whole-object GET is not attributable to the part-scoped HEAD. The
# controls establish that the same upload, read the same way, is byte-exact when
# no HEAD and when a plain HEAD precede it.
#
# T11c above (`head-object --part-number 1`) MUST STAY. That call is what surfaced
# this defect, as a fixture precondition for an unrelated spec; removing it would
# make the group blind to a regression.
echo ""
echo "T11i-T11n: part-scoped HEAD must not poison the whole-object cache entry"

# 15 MiB at the forced 5 MiB chunk size is a 3-part multipart — enough for the
# defect (which needs only >1 part) at a third of the measured fixture's size and
# transfer time. Poisoning would show as 5,242,880 of 15,728,640 bytes.
T11P_SRC="${WORKDIR}/t11-poison-src.bin"
dd if=/dev/urandom of="$T11P_SRC" bs=1M count=15 2>/dev/null
T11P_SIZE=$(wc -c < "$T11P_SRC")
T11P_PART_SIZE=5242880

t11p_upload() {  # $1 = key suffix
    AWS_CONFIG_FILE="$T11C_CFG" aws s3 cp "$T11P_SRC" "s3://${BUCKET}/$(dv_key "$1")" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null || true
}
t11p_get_verdict() {  # $1 = key suffix, $2 = assertion name, $3 = mode description
    local dest="${WORKDIR}/$1.get" rc=0 got
    aws s3 cp "s3://${BUCKET}/$(dv_key "$1")" "$dest" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet \
        2>"${WORKDIR}/$1.err" || rc=$?
    got=$(wc -c < "$dest" 2>/dev/null || echo 0)
    if [[ "$rc" == "0" ]] && cmp -s "$T11P_SRC" "$dest"; then
        pass "$2: whole-object GET byte-exact after $3"
    elif [[ "$rc" != "0" ]]; then
        fail "$2: download itself FAILED rc=${rc} after $3 (transfer failure, not truncation): $(head -c 160 "${WORKDIR}/$1.err" | tr '\n' ' ')"
    elif [[ "$got" == "$T11P_PART_SIZE" ]]; then
        fail "$2: TRUNCATED TO EXACTLY ONE PART after $3 — got ${got} of ${T11P_SIZE} bytes with rc=0. This is the part-scoped-HEAD poisoning signature."
    else
        fail "$2: WRONG after $3 — got ${got} of ${T11P_SIZE} bytes, rc=0: $(cmp "$T11P_SRC" "$dest" 2>&1 | head -1)"
    fi
}

# --- Mode 1 (control): no HEAD through the proxy at all.
t11p_upload "t11-mode-none.bin"
t11p_get_verdict "t11-mode-none.bin" "T11i" "no HEAD through the proxy (control)"

# --- Mode 2 (control): a plain HEAD first.
t11p_upload "t11-mode-plain.bin"
aws s3api head-object --bucket "$BUCKET" --key "$(dv_key t11-mode-plain.bin)" \
    --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" >/dev/null 2>&1 || true
t11p_get_verdict "t11-mode-plain.bin" "T11j" "a plain HEAD (control)"

# --- Mode 3: a part-scoped HEAD FIRST. This is the trigger.
t11p_upload "t11-mode-part.bin"
T11P_HEAD=$(aws s3api head-object --bucket "$BUCKET" --key "$(dv_key t11-mode-part.bin)" \
    --part-number 1 --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" 2>/dev/null || echo '{}')

# T11k/T11l: the part query must get the PART's answer. This is the second defect
# in its own right — with a whole-object entry cached first it used to be answered
# from that entry, returning the object's length and no PartsCount. Asserting it
# separately means that half has coverage instead of being implied.
T11P_HEAD_LEN=$(echo "$T11P_HEAD" | python3 -c "import json,sys; print(json.load(sys.stdin).get('ContentLength','UNREADABLE'))" 2>/dev/null || echo "UNREADABLE")
T11P_HEAD_PC=$(echo "$T11P_HEAD" | python3 -c "import json,sys; print(json.load(sys.stdin).get('PartsCount','UNREADABLE'))" 2>/dev/null || echo "UNREADABLE")
if (( T11_NO_PART_HEAD )); then
    notrun "T11k: ${T11_PART_HEAD_WHY}"
    notrun "T11l: ${T11_PART_HEAD_WHY}"
else
    assert_eq "T11k: part-scoped HEAD reports the PART's length" "$T11P_PART_SIZE" "$T11P_HEAD_LEN"
    assert_eq "T11l: part-scoped HEAD reports a PartsCount" "3" "$T11P_HEAD_PC"
fi

# T11m: THE assertion. A plain HEAD after the part-scoped one must report the
# OBJECT's length. Before the fix this returned the part's length, and the entry
# stayed poisoned for its whole TTL.
T11P_PLAIN_LEN=$(aws s3api head-object --bucket "$BUCKET" --key "$(dv_key t11-mode-part.bin)" \
    --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --query 'ContentLength' --output text 2>/dev/null || echo "UNREADABLE")
# Where the origin answers the part-scoped HEAD with the whole object's length, no part length can reach the
# whole-object entry, so T11m and T11n would pass whatever the proxy did with it.
if (( T11_NO_PART_HEAD )); then
    notrun "T11m: ${T11_PART_HEAD_WHY}; no part length can reach the whole-object entry, so this would pass whatever the proxy does"
else
    assert_eq "T11m: plain HEAD after a part-scoped HEAD still reports the OBJECT's length" \
        "$T11P_SIZE" "$T11P_PLAIN_LEN"
fi
# T11n: and the read itself is byte-exact, which is what the client actually cares
# about and what was silently wrong.
if (( T11_NO_PART_HEAD )); then
    notrun "T11n: ${T11_PART_HEAD_WHY}; no part length can reach the whole-object entry, so this would pass whatever the proxy does"
else
    t11p_get_verdict "t11-mode-part.bin" "T11n" "a part-scoped HEAD as the FIRST HEAD for the key"
fi

