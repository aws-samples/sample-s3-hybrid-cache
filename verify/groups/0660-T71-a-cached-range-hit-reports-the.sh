# DV_GROUP=T71 DV_ORDER=0660 DV_LINES=12 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T71
DV_ORDER=0660
DV_LINES=12
# >>> GROUP T71 (selectable alone: DV_ONLY_GROUP=T71; the selector near the top extracts exactly this block)
# ── T71: a cached range hit reports the OBJECT's size in Content-Range ──────────────
echo ""
echo "T71: Content-Range total on a cached range hit equals the object's size"
echo "  GROUP_START_EPOCH T71 $(date +%s)"
# DEFECT (3.0.0, found by the rolling-upgrade test): a cached range hit answered
# `Content-Range: bytes S-E/T` with T the RANGE's length, not the object's. Recorded red:
# `bytes 16777216-20971519/4194304`, which s3transfer rejects. The body bytes are right, so
# no byte-comparing group sees it. The arm that built it served a stored extent from the
# proxy's memory, which no longer exists; every cache-hit range arm now builds the total
# from the cached metadata's content_length (`build_content_range_header`), and this group
# keeps that true for the arms that serve a stored extent from the cache volume.
#
# PREDICATE (per case): on a request whose response carries `X-Cache: HIT`, the status is
#   206, the Content-Range VALUE is exactly `bytes S-E/<object size>`, Content-Length is
#   E-S+1 and the body's sha256 equals the fixture slice. Both the header received and the
#   one expected are printed on failure.
# CACHE HIT IS ESTABLISHED, NOT ASSUMED, AND ON THE JUDGED REQUEST: each case repeats its
#   range GET (up to 15 times, 1 s apart) until a response carries `X-Cache: HIT`, which
#   every response served from the cache carries. The response of that request is the one
#   judged. If no response ever carries it, correct headers are APPARATUS (the cache path
#   was not observed, the verdict is UNKNOWN), wrong headers are still FAIL.
# FIXTURES: a 24 MiB single-part object and a 40 MiB object in five 8 MiB parts, under
#   ${RUN_ID}/t71/. The multipart object is written and fully GET-warmed through T71_PROXY.
#   The single-part object is seeded DIRECT to S3 (a put-object through the proxy is stored
#   as ONE whole-object extent, so no extent shorter than the object would exist and T71b and
#   T71j could never go red) and warmed through T71_PROXY by one ranged GET `bytes=0-8388607`
#   before any full read, so its .meta holds exactly that 8 MiB extent.
# EXACT EXTENTS: the arm that built the wrong total was reached only when the
#   request equals a STORED extent. A sub-range is served by the buffered path, so it is
#   kept only as a labelled CONTROL (T71c, T71i: expected PASS on a defective binary too).
#   Stored extents are read from the object's .meta under CACHE_DIR (find_cache_meta);
#   a case whose extent is not stored is NOT-RUN, never a pass. The single-part case
#   asks for the stored 0-8388607 extent, shorter than the object, else defective and
#   correct totals coincide and the line could not go red.
# CASES: single-part exact extent (T71b), single-part sub-range control (T71c);
#   multipart first part (T71d), interior part (T71e), last part by explicit range
#   (T71f), suffix -8 MiB (T71g), open-ended 32 MiB- (T71h), sub-range control (T71i);
#   AWS CLI exact extents (T71j single-part, T71k multipart interior part), each judged by its
#   exit status, its body and the ContentRange the CLI reports, whose total must be the
#   object's size (s3api get-object prints a wrong total without failing); aws s3 cp (T71l).
# FIXED LINE COUNT: twelve (T71a-T71l) in every state. An unmet setup emits NOT-RUN on
#   every line; NOT-RUN is not a pass.
# RUN ALONE (red side, no other group touched): DV_ONLY_GROUP=T71 bash deployment-verification.sh
T71_PROXY="${T71_PROXY:-${T57_PROXY:-${DV_P1}}}"
T71_MIB=1048576
T71_PREFIX="$(dv_key t71)"
T71_DIR="${WORKDIR}/t71"
declare -A T71_V=()
T71_SETUP_MSG="setup not attempted"
# t71_xcache HDR: true when the LAST response in the header dump carries X-Cache: HIT.
t71_xcache() {
    awk '/^HTTP\//{h=0} tolower($0) ~ /^x-cache:[[:space:]]*hit/{h=1} END{exit h?0:1}' "$1" 2>/dev/null
}
# t71_extents KEY_FRAGMENT: sorted "start-end" extents of the key's .meta, one per line (empty if none).
t71_extents() {
    local m
    m=$(find_cache_meta "$1" | head -1)
    [[ -n "$m" ]] || return 0
    python3 -c '
import json, sys
try:
    m = json.load(open(sys.argv[1]))
    for r in sorted(m.get("ranges", []), key=lambda r: r["start"]):
        print("%d-%d" % (r["start"], r["end"]))
except Exception:
    pass
' "$m" 2>/dev/null || true
}
# t71_has LIST S E: true when the extent list holds exactly S-E.
# t71_noext DEFAULT: the NOT-RUN verdict for an exact-extent line whose extent is not stored: the cache volume's reason
# (lib/cache_volume.sh dv_cache_volume_why) when the .meta cannot be read at all, else DEFAULT.
t71_noext() { if [[ -n "${T71_CV:-}" ]]; then echo "notrun|${T71_CV}, so the stored extents cannot be read from the .meta"; else echo "notrun|$1"; fi; }
t71_has() { printf '%s\n' "$1" | grep -qx "$2-$3"; }
t71_get() {
    curl -s --proxy "$(dv_px "${T71_PROXY}")" --connect-timeout 10 --max-time 60 \
        -H "Range: $2" -D "$4" -o "$3" "$1" >/dev/null 2>&1  # $2 is "bytes=S-E"; curl -r would send "bytes=bytes=S-E", which S3 ignores (200, whole object)
}
t71_sha() { sha256sum "$1" 2>/dev/null | awk '{print $1}'; }
t71_slice_sha() { tail -c +$(( $2 + 1 )) "$1" | head -c "$3" | sha256sum | awk '{print $1}'; }
t71_cli() {
    HTTP_PROXY="$(dv_px "${T71_PROXY}")" NO_PROXY="169.254.169.254" aws "$@" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --no-cli-pager
}
# t71_case ID LABEL URL TOTAL FILE SPEC S E [EXTENTS]
# With EXTENTS given, the request must equal a stored extent S-E or the line is NOT-RUN.
t71_case() {
    local id="$1" label="$2" url="$3" total="$4" file="$5" spec="$6" s="$7" e="$8"
    if [[ $# -ge 9 ]] && ! t71_has "$9" "$s" "$e"; then
        T71_V[$id]="$(t71_noext "PRECONDITION MISSING: ${label}: ${spec} resolves to ${s}-${e}, which is not a stored extent in the .meta (stored: $(printf '%s' "$9" | tr '\n' ' ' | head -c 200)), so the exact-extent arm cannot be reached")"
        return 0
    fi
    local try hit=false hdr body status cr crv cl exp_len want got problems=""
    hdr="${T71_DIR}/${id}.hdr"
    body="${T71_DIR}/${id}.body"
    for try in $(seq 1 15); do
        rm -f "$hdr"
        t71_get "$url" "$spec" "$body" "$hdr"
        if [[ -s "$hdr" ]] && t71_xcache "$hdr"; then hit=true; break; fi
        sleep 1
    done
    if [[ ! -s "$hdr" ]]; then
        T71_V[$id]="apparatus|${label}: no response headers from ${T71_PROXY}:${DV_PROXY_PORT} for ${spec}; the verdict is UNKNOWN"
        return 0
    fi
    status=$(grep '^HTTP/' "$hdr" | tail -1 | awk '{print $2}')
    cr=$(grep -i '^content-range:' "$hdr" | tail -1 | tr -d '\r')
    crv="${cr#*: }"
    cl=$(grep -i '^content-length:' "$hdr" | tail -1 | tr -d '\r' | awk '{print $2}')
    exp_len=$(( e - s + 1 ))
    want=$(t71_slice_sha "$file" "$s" "$exp_len")
    got=$(t71_sha "$body")
    [[ "$status" == "206" ]] || problems+=" status=${status:-none} (want 206);"
    [[ "$crv" == "bytes ${s}-${e}/${total}" ]] || problems+=" Content-Range received '${cr:-none}', expected 'bytes ${s}-${e}/${total}' (total received '${crv##*/}', object size ${total});"
    [[ "$cl" == "$exp_len" ]] || problems+=" Content-Length received '${cl:-none}', expected ${exp_len};"
    [[ -n "$got" && "$got" == "$want" ]] || problems+=" body sha256 ${got:-none} != fixture slice ${want};"
    if [[ -n "$problems" ]]; then
        T71_V[$id]="fail|${label} ${spec} on ${T71_PROXY} (X-Cache: HIT observed: ${hit}):${problems}"
    elif [[ "$hit" == "true" ]]; then
        T71_V[$id]="pass|${label} ${spec}: a cache hit (X-Cache: HIT) answered 206 'bytes ${s}-${e}/${total}', Content-Length ${exp_len}, body equals the fixture slice"
    else
        T71_V[$id]="apparatus|${label} ${spec}: headers and body are correct but no response in 15 attempts carried X-Cache: HIT from ${T71_PROXY}, so the cache path was not observed; the verdict on it is UNKNOWN"
    fi
}
t71_mpu() {
    local key="$(dv_scope "$1")" dir="$2" up n etag parts=""
    up=$(t71_cli s3api create-multipart-upload --bucket "$BUCKET" --key "$key" --query UploadId --output text 2>/dev/null) || return 1
    [[ -n "$up" && "$up" != "None" ]] || return 1
    n=0
    for p in "$dir"/part-*; do
        n=$(( n + 1 ))
        etag=$(t71_cli s3api upload-part --bucket "$BUCKET" --key "$key" --part-number "$n" --upload-id "$up" \
            --body "$p" --query ETag --output text 2>/dev/null) || { t71_cli s3api abort-multipart-upload --bucket "$BUCKET" --key "$key" --upload-id "$up" >/dev/null 2>&1; return 1; }
        [[ -n "$etag" && "$etag" != "None" ]] || { t71_cli s3api abort-multipart-upload --bucket "$BUCKET" --key "$key" --upload-id "$up" >/dev/null 2>&1; return 1; }
        parts+="${n}=${etag} "
    done
    python3 -c "import json,sys; print(json.dumps({'Parts':[{'PartNumber':int(a.split('=',1)[0]),'ETag':a.split('=',1)[1]} for a in sys.argv[1:]]}))" $parts > "${dir}/complete.json" \
        || { t71_cli s3api abort-multipart-upload --bucket "$BUCKET" --key "$key" --upload-id "$up" >/dev/null 2>&1; return 1; }
    t71_cli s3api complete-multipart-upload --bucket "$BUCKET" --key "$key" --upload-id "$up" \
        --multipart-upload "file://${dir}/complete.json" >/dev/null 2>&1 \
        || { t71_cli s3api abort-multipart-upload --bucket "$BUCKET" --key "$key" --upload-id "$up" >/dev/null 2>&1; return 1; }
}
t71_emit() {
    local id="$1" v kind msg
    v="${T71_V[$id]:-notrun|${T71_SETUP_MSG}}"
    kind="${v%%|*}"
    msg="${v#*|}"
    case "$kind" in
        pass)      pass "${id}: ${msg}" ;;
        fail)      fail "${id}: ${msg}" ;;
        apparatus) apparatus "${id}: ${msg}" ;;
        *)         notrun "${id}: ${msg}" ;;
    esac
}
T71_SETUP=ok
T71_S_KEY="$(dv_key t71/single-24m.bin)"
T71_M_KEY="$(dv_key t71/multi-40m.bin)"
T71_S_SIZE=$(( 24 * T71_MIB ))
T71_M_SIZE=$(( 40 * T71_MIB ))
mkdir -p "$T71_DIR/mparts"
if [[ "$T71_SETUP" == "ok" ]]; then
    head -c "$T71_M_SIZE" /dev/urandom > "${T71_DIR}/multi.bin"
    head -c "$T71_S_SIZE" "${T71_DIR}/multi.bin" > "${T71_DIR}/single.bin"
    split -b $(( 8 * T71_MIB )) -d "${T71_DIR}/multi.bin" "${T71_DIR}/mparts/part-"
    if ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$T71_S_KEY" --body "${T71_DIR}/single.bin" \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --no-cli-pager >/dev/null 2>&1 \
        || ! t71_mpu "$T71_M_KEY" "${T71_DIR}/mparts"; then
        T71_SETUP=apparatus
        T71_SETUP_MSG="APPARATUS: the fixtures could not be written (single-part direct to S3, multipart through ${T71_PROXY}:${DV_PROXY_PORT}) (the direct put-object or the multipart upload failed); the verdict is UNKNOWN"
    fi
fi
if [[ "$T71_SETUP" == "ok" ]]; then
    T71_S_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/${T71_S_KEY}" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 900 --no-cli-pager 2>/dev/null)
    T71_M_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/${T71_M_KEY}" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 900 --no-cli-pager 2>/dev/null)
    if [[ -z "$T71_S_URL" || -z "$T71_M_URL" ]]; then
        T71_SETUP=notrun
        T71_SETUP_MSG="PRECONDITION MISSING: aws s3 presign returned no URL for the fixtures"
    fi
fi
if [[ "$T71_SETUP" == "ok" ]]; then
    # Warm: the single-part object by ONE ranged GET of its first 8 MiB through the pinned proxy (before any full read, so the .meta holds exactly that extent); the multipart object by a full GET.
    t71_get "$T71_S_URL" "bytes=0-$((8*T71_MIB-1))" "${T71_DIR}/warm-s.bin" "${T71_DIR}/warm-s.hdr" || true
    t71_cli s3api get-object --bucket "$BUCKET" --key "$T71_M_KEY" "${T71_DIR}/warm-m.bin" >/dev/null 2>&1 || true
    T71_SETUP_MSG="fixtures written and warmed through ${T71_PROXY}"
    T71_V[T71a]="pass|fixtures written (24 MiB single-part seeded direct to S3 and warmed by a ranged GET of bytes=0-8388607, 40 MiB in five 8 MiB parts written through the proxy), presigned and warmed through ${T71_PROXY}"
    # The stored extents, read from each object's .meta (written when the warm read lands).
    T71_S_EXT=""; T71_M_EXT=""
    T71_CV="$(dv_cache_volume_why)"
    T71_POLLS=20; [[ -n "$T71_CV" ]] && T71_POLLS=0
    for t71_i in $(seq 1 "$T71_POLLS"); do
        T71_S_EXT=$(t71_extents "t71/single-24m.bin")
        T71_M_EXT=$(t71_extents "t71/multi-40m.bin")
        [[ -n "$T71_S_EXT" && -n "$T71_M_EXT" ]] && break
        sleep 1
    done
    P8=$(( 8 * T71_MIB ))
    # Single-part exact extent: the 0-8388607 extent the warm GET stored (shorter than the object, else defective and correct totals coincide).
    T71_SX_S=""; T71_SX_E=""
    if t71_has "$T71_S_EXT" 0 "$((P8-1))"; then T71_SX_S=0; T71_SX_E=$((P8-1)); fi
    if [[ -n "$T71_SX_S" ]]; then
        t71_case T71b "single-part, exact stored extent" "$T71_S_URL" "$T71_S_SIZE" "${T71_DIR}/single.bin" "bytes=${T71_SX_S}-${T71_SX_E}" "$T71_SX_S" "$T71_SX_E" "$T71_S_EXT"
    else
        T71_V[T71b]="$(t71_noext "PRECONDITION MISSING: the single-part object's .meta does not list the 0-$((P8-1)) extent the warm GET should have stored (stored: $(printf '%s' "${T71_S_EXT:-none}" | tr '\n' ' ')), so the exact-extent arm cannot be reached")"
    fi
    t71_case T71c "single-part, sub-range CONTROL (not an exact extent; expected PASS on both binaries)" "$T71_S_URL" "$T71_S_SIZE" "${T71_DIR}/single.bin" "bytes=$((1*T71_MIB))-$((4*T71_MIB-1))" $((1*T71_MIB)) $((4*T71_MIB-1))
    t71_case T71d "multipart, first part exact" "$T71_M_URL" "$T71_M_SIZE" "${T71_DIR}/multi.bin" "bytes=0-$((P8-1))" 0 $((P8-1)) "$T71_M_EXT"
    t71_case T71e "multipart, interior part exact" "$T71_M_URL" "$T71_M_SIZE" "${T71_DIR}/multi.bin" "bytes=${P8}-$((2*P8-1))" "$P8" $((2*P8-1)) "$T71_M_EXT"
    t71_case T71f "multipart, last part exact" "$T71_M_URL" "$T71_M_SIZE" "${T71_DIR}/multi.bin" "bytes=$((4*P8))-$((T71_M_SIZE-1))" $((4*P8)) $((T71_M_SIZE-1)) "$T71_M_EXT"
    t71_case T71g "multipart, suffix resolving to the last part" "$T71_M_URL" "$T71_M_SIZE" "${T71_DIR}/multi.bin" "bytes=-${P8}" $((T71_M_SIZE-P8)) $((T71_M_SIZE-1)) "$T71_M_EXT"
    t71_case T71h "multipart, open-ended resolving to the last part" "$T71_M_URL" "$T71_M_SIZE" "${T71_DIR}/multi.bin" "bytes=$((4*P8))-" $((4*P8)) $((T71_M_SIZE-1)) "$T71_M_EXT"
    t71_case T71i "multipart, sub-range CONTROL (not an exact extent; expected PASS on both binaries)" "$T71_M_URL" "$T71_M_SIZE" "${T71_DIR}/multi.bin" "bytes=$((9*T71_MIB))-$((12*T71_MIB-1))" $((9*T71_MIB)) $((12*T71_MIB-1))
    # Client-side check: the AWS CLI on exact stored extents, twice each: exit status, body, and the ContentRange it reports
    #   (s3api get-object prints the header's value and does not reject a wrong total; s3transfer, T71l, does).
    t71_pairs=()
    if [[ -n "$T71_SX_S" ]]; then
        t71_pairs+=("T71j:${T71_S_KEY}:${T71_DIR}/single.bin:${T71_SX_S}:${T71_SX_E}:${T71_S_SIZE}")
    else
        T71_V[T71j]="$(t71_noext "PRECONDITION MISSING: the single-part 0-$((P8-1)) extent is not stored (see T71b)")"
    fi
    if t71_has "$T71_M_EXT" "$P8" "$((2*P8-1))"; then
        t71_pairs+=("T71k:${T71_M_KEY}:${T71_DIR}/multi.bin:${P8}:$((2*P8-1)):${T71_M_SIZE}")
    else
        T71_V[T71k]="$(t71_noext "PRECONDITION MISSING: ${P8}-$((2*P8-1)) is not a stored extent of the multipart object (see T71e)")"
    fi
    for t71_pair in "${t71_pairs[@]}"; do
        IFS=: read -r t71_id t71_key t71_file t71_s t71_e t71_total <<< "$t71_pair"
        t71_rc=0
        t71_crs=""
        t71_cr_bad=0
        for t71_i in 1 2; do
            t71_cli s3api get-object --bucket "$BUCKET" --key "$(dv_scope "$t71_key")" --range "bytes=${t71_s}-${t71_e}" \
                "${T71_DIR}/${t71_id}.body" >"${T71_DIR}/${t71_id}.json" 2>"${T71_DIR}/${t71_id}.err" || t71_rc=$?
            # NONE when the CLI printed no ContentRange, UNREADABLE when its output is not JSON.
            t71_cr=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1])).get("ContentRange") or "NONE")' \
                "${T71_DIR}/${t71_id}.json" 2>/dev/null || echo UNREADABLE)
            t71_crs+="${t71_crs:+, }'${t71_cr}'"
            [[ "$t71_cr" == "bytes ${t71_s}-${t71_e}/${t71_total}" ]] || t71_cr_bad=1
        done
        t71_want=$(t71_slice_sha "$t71_file" "$t71_s" $(( t71_e - t71_s + 1 )))
        t71_got=$(t71_sha "${T71_DIR}/${t71_id}.body")
        if (( t71_rc == 0 && t71_cr_bad == 0 )) && [[ "$t71_got" == "$t71_want" ]]; then
            T71_V[$t71_id]="pass|aws s3api get-object --range bytes=${t71_s}-${t71_e} (a stored extent) through ${T71_PROXY} twice: exit 0, ContentRange 'bytes ${t71_s}-${t71_e}/${t71_total}' both times (the object's size) and the body equals the fixture slice"
        else
            T71_V[$t71_id]="fail|aws s3api get-object --range bytes=${t71_s}-${t71_e} (a stored extent) through ${T71_PROXY}: exit ${t71_rc}, ContentRange received ${t71_crs}, expected 'bytes ${t71_s}-${t71_e}/${t71_total}' (object size ${t71_total}), body sha256 ${t71_got:-none} vs fixture slice ${t71_want}, error text: $(tr '\n' ' ' < "${T71_DIR}/${t71_id}.err" | head -c 400)"
        fi
    done
    # s3transfer: a whole-object download of the multipart fixture is issued as 8 MiB ranged GETs, the stored part extents, validated by Content-Range.
    t71_rc=0
    for t71_i in 1 2; do
        rm -f "${T71_DIR}/l.out"
        HTTP_PROXY="$(dv_px "${T71_PROXY}")" NO_PROXY="169.254.169.254" aws s3 cp "s3://${BUCKET}/${T71_M_KEY}" "${T71_DIR}/l.out" \
            --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet --no-cli-pager 2>"${T71_DIR}/l.err" || t71_rc=$?
    done
    if (( t71_rc == 0 )) && [[ "$(t71_sha "${T71_DIR}/l.out")" == "$(t71_sha "${T71_DIR}/multi.bin")" ]]; then
        T71_V[T71l]="pass|aws s3 cp of the 40 MiB multipart object through ${T71_PROXY} twice (8 MiB ranged GETs checked by s3transfer): exit 0 and the bytes equal the fixture"
    else
        T71_V[T71l]="fail|aws s3 cp of the 40 MiB multipart object through ${T71_PROXY}: exit ${t71_rc}, error text: $(tr '\n' ' ' < "${T71_DIR}/l.err" | head -c 400)"
    fi
fi
for t71_id in T71a T71b T71c T71d T71e T71f T71g T71h T71i T71j T71k T71l; do
    if [[ "$T71_SETUP" == "apparatus" && -z "${T71_V[$t71_id]:-}" ]]; then
        T71_V[$t71_id]="apparatus|${T71_SETUP_MSG}"
    fi
    t71_emit "$t71_id"
done
# <<< GROUP T71
