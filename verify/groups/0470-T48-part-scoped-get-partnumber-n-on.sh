# DV_GROUP=T48 DV_ORDER=0470 DV_LINES=5 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T48
DV_ORDER=0470
DV_LINES=5
# ── T48: part-scoped GET (?partNumber=N) on the read path ─────────────────────
#
# The GET-side analogue of T11i-T11n, which covers part-scoped HEAD. That group
# found a silent truncation present from v0.5.0 to 2.5.0: one
# `HEAD ?partNumber=N` poisoned the whole-object cache entry, and later reads
# returned a single part's bytes with an HTTP 200. This group asks the same
# question of `GET ?partNumber=N`, which was covered by nothing.
#
# WHY IT WAS WORTH ASKING. Part-scoped GET is not a hypothetical shape. It is on
# the default download path of the Rust transfer manager: when checksum
# validation is on and the object is multipart, the client re-issues discovery as
# `GET ?partNumber=1` specifically to learn the stored part size, so it can align
# every subsequent range to a stored part boundary
# (`operation/download/discovery.rs` → `discover_obj_with_get_first_part`, which
# sets `set_range(None)` and `set_part_number(Some(1))`). The Java and PHP
# transfer managers expose the same thing as a part-based multipart download
# mode. So a real client's FIRST request for a multipart object can be a
# part-scoped GET — which is precisely the ordering that made the HEAD defect
# damaging.
#
# ORDER IS THE EXPERIMENT, exactly as in T11i-T11n. The part-scoped GET must be
# the FIRST request this suite makes for its key. If a plain whole-object read
# lands first, the clean entry masks the poisoning and the part-scoped request is
# answered from it, which tests the second defect rather than the absence of the
# first. The fixture is therefore seeded DIRECT to S3 (dualstack, bypassing the
# proxy) rather than uploaded through it: an upload through the proxy is
# write-through cached, which would pre-create exactly the clean whole-object
# entry this group must not have.
#
# NOT SHOWN FAILING FIRST, AND POSSIBLY NOT NEEDED. This is new coverage of
# existing behaviour, in the same category the T46 banner describes for
# T46a-T46c: there is no known part-scoped-GET defect to reproduce. If T48d
# fails on its first fleet run, that is a live bug rather than a fixture problem,
# and the fix's red-then-green demonstration then comes for free. If it passes,
# the honest statement is "the GET path does not share the HEAD path's defect",
# and the group's value is regression cover rather than a fix.
echo ""
echo "T48: part-scoped GET (?partNumber=N) does not poison the whole-object entry"
echo "  GROUP_START_EPOCH T48 $(date +%s)"
T48_KEY="$(dv_key t48-parts.bin)"
T48_CONTROL_KEY="$(dv_key t48-control.bin)"
T48_SRC="${WORKDIR}/t48-source.bin"
T48_WHOLE="${WORKDIR}/t48-whole.bin"
T48_CONTROL_SRC="${WORKDIR}/t48-control-source.bin"
T48_CONTROL_OUT="${WORKDIR}/t48-control-out.bin"
# 24 MiB in 8 MiB parts = 3 parts. The part size must be at or above S3's 5 MiB
# minimum, and the object must be multipart for partNumber to mean anything —
# a part-scoped request against a single-part object is a different case and
# would make this group vacuous.
T48_PART_MIB=8
T48_PARTS=3
T48_SIZE_MIB=$((T48_PART_MIB * T48_PARTS))
T48_EXPECTED_PART_BYTES=$((T48_PART_MIB * 1048576))

dd if=/dev/urandom of="$T48_SRC" bs=1M count="$T48_SIZE_MIB" 2>/dev/null

# Seed direct to S3 as a real multipart upload. The CLI thresholds are set
# explicitly so the part layout is known rather than inferred from CLI defaults,
# which is what T48b's byte-exact part-length assertion depends on. They are set on
# a run-scoped copy of the CLI config (dv_cli_config_scoped), never on the
# operator's own file, and every CLI call up to dv_cli_config_restore below reads it.
dv_cli_config_scoped t48
HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" \
    aws configure set default.s3.multipart_threshold "${T48_PART_MIB}MB" 2>/dev/null || true
HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" \
    aws configure set default.s3.multipart_chunksize "${T48_PART_MIB}MB" 2>/dev/null || true
HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$T48_SRC" "s3://${BUCKET}/${T48_KEY}" \
    --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet 2>/dev/null

# Confirm the fixture really is multipart with the expected part count, direct
# from S3. Without this the group can pass vacuously against a single-part
# object, which is the T11/T11b trap: part count alone stayed green for the life
# of the feature while nothing was cached.
if dv_part_head_absent; then
    T48_PARTS_ACTUAL=$(dv_etag_parts "$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object \
        --bucket "$BUCKET" --key "$T48_KEY" \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" \
        --query 'ETag' --output text 2>/dev/null || echo "none")")
else
    T48_PARTS_ACTUAL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object \
        --bucket "$BUCKET" --key "$T48_KEY" --part-number 1 \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" \
        --query 'PartsCount' --output text 2>/dev/null || echo "none")
fi
assert_eq "T48a: fixture is a ${T48_PARTS}-part multipart object (precondition, $(dv_direct_parts_how))" \
    "$T48_PARTS" "$T48_PARTS_ACTUAL"

# ── T48b/T48c: the part-scoped GET itself, and it must be FIRST ──────────────
T48_PART_OUT="${WORKDIR}/t48-part1.bin"
T48_PART_JSON=$(aws s3api get-object --bucket "$BUCKET" --key "$T48_KEY" \
    --part-number 1 --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" \
    "$T48_PART_OUT" 2>"${WORKDIR}/t48-part.err" || echo "FAILED")

if [[ "$T48_PART_JSON" == "FAILED" ]]; then
    fail "T48b: part-scoped GET through the proxy failed: $(head -c 200 "${WORKDIR}/t48-part.err" | tr '\n' ' ')"
    notrun "T48c: skipped — part-scoped GET did not return"
else
    T48_PART_LEN=$(wc -c < "$T48_PART_OUT" | tr -d ' ')
    assert_eq "T48b: part-scoped GET returns exactly part 1's bytes, not the whole object" \
        "$T48_EXPECTED_PART_BYTES" "$T48_PART_LEN"
    T48_PART_PC=$(echo "$T48_PART_JSON" | python3 -c \
        'import sys,json; print(json.load(sys.stdin).get("PartsCount","none"))' 2>/dev/null || echo "none")
    assert_eq "T48c: part-scoped GET reports PartsCount" "$T48_PARTS" "$T48_PART_PC"
fi

# ── T48d: the anti-poisoning assertion ──────────────────────────────────────
# A whole-object GET AFTER the part-scoped one must return the whole object. On
# the HEAD path this is exactly what failed: the part-scoped response's length
# was written into the whole-object entry, and the next read returned one part's
# bytes with a 200 rather than an error, so nothing surfaced as a failure.
# Byte-exactness AND length are both asserted, because a truncation that happens
# to land on a part boundary is still byte-identical to a prefix of the source.
T48_WHOLE_RC=0
aws s3 cp "s3://${BUCKET}/${T48_KEY}" "$T48_WHOLE" \
    --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null || T48_WHOLE_RC=$?
if [[ "$T48_WHOLE_RC" != "0" || ! -f "$T48_WHOLE" ]]; then
    fail "T48d: whole-object GET after a part-scoped GET failed (rc=${T48_WHOLE_RC})"
else
    T48_WHOLE_LEN=$(wc -c < "$T48_WHOLE" | tr -d ' ')
    if [[ "$T48_WHOLE_LEN" == "$((T48_SIZE_MIB * 1048576))" ]] && diff -q "$T48_SRC" "$T48_WHOLE" >/dev/null 2>&1; then
        pass "T48d: whole-object GET after a part-scoped GET returns all ${T48_WHOLE_LEN} bytes byte-exact (the part-scoped request did not poison the whole-object entry)"
    else
        fail "T48d: whole-object GET after a part-scoped GET returned ${T48_WHOLE_LEN} bytes against an expected $((T48_SIZE_MIB * 1048576)) (byte-exact: $(diff -q "$T48_SRC" "$T48_WHOLE" >/dev/null 2>&1 && echo yes || echo no)) — a part-scoped GET appears to have poisoned the whole-object cache entry, the GET-path analogue of the HEAD defect T11i-T11n covers. If the length equals one part (${T48_EXPECTED_PART_BYTES}), that is the same signature."
    fi
fi

# ── T48e: control ───────────────────────────────────────────────────────────
# A multipart key that NEVER receives a part-scoped request must read back whole.
# Without this, a T48d failure is ambiguous between "part-scoped GET poisoned the
# entry" and "multipart objects do not read back correctly at all", which are
# different bugs with different owners. This is the same control-key technique
# T21, T36 and T38e use.
cp "$T48_SRC" "$T48_CONTROL_SRC"
HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$T48_CONTROL_SRC" "s3://${BUCKET}/${T48_CONTROL_KEY}" \
    --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet 2>/dev/null
T48_CONTROL_RC=0
aws s3 cp "s3://${BUCKET}/${T48_CONTROL_KEY}" "$T48_CONTROL_OUT" \
    --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null || T48_CONTROL_RC=$?
if [[ "$T48_CONTROL_RC" == "0" && -f "$T48_CONTROL_OUT" ]]; then
    assert_file_eq "T48e: a multipart key that never received a part-scoped request reads back byte-exact (control — isolates T48d's cause)" \
        "$T48_CONTROL_SRC" "$T48_CONTROL_OUT"
else
    fail "T48e: control whole-object GET failed (rc=${T48_CONTROL_RC}) — T48d's result cannot be attributed to the part-scoped request without this"
fi

# Later groups read the operator's own CLI config again, unchanged.
dv_cli_config_restore
rm -f "$T48_SRC" "$T48_WHOLE" "$T48_PART_OUT" "${WORKDIR}/t48-part.err" \
    "$T48_CONTROL_SRC" "$T48_CONTROL_OUT"

