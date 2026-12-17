# DV_GROUP=T82 DV_ORDER=0770 DV_LINES=8 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T82
DV_ORDER=0770
DV_LINES=8
# >>> GROUP T82 (selectable alone: DV_ONLY_GROUP=T82; the selector near the top extracts exactly this block)
# ── T82: after an overwrite outside the fleet, a GET with part of the old version cached gets the new version ──
echo ""
echo "T82: after an overwrite outside the fleet, a GET with part of the old version cached gets the new version, whole and at its new length"
echo "  GROUP_START_EPOCH T82 $(date +%s)"
# PREDICATE. A key whose cache holds part of an old version (here the first quarter of 4 MiB,
#   read through the pinned proxy with a signed Range) is overwritten DIRECT to S3, so the fleet never sees the write.
#   - A plain GET (no Range) fills the hole with a Range pinned to the cached version; S3 answers 412. 3.0.6's Err arm of
#     forward_range_request_to_s3 then called fetch_complete_range_from_s3 with a minted bytes=0-{old_len-1}, so the
#     client got 206 and the new version cut at the old length. At the tip that arm streams the whole object
#     (stream_range_from_s3_with_caching with full_object, src/http_proxy.rs, the Err arm after the pinned fetch), so
#     the answer is 200, no Content-Range, the new length, the new ETag and the new bytes (T82a grown, T82b shrunk,
#     T82c same length).
#   - An unsigned client Range (a presigned URL) was clamped to the cached length at parse and forwarded clamped after
#     the version was shown changed; at the tip, once the cached version is shown gone the client's own Range goes to
#     S3 verbatim (T82d end past the old length, T82e open-ended, T82f suffix). T82g is the same crossing range on an
#     entry a write-through PUT filled whole (the CHANGED OBJECT revalidation arm).
#   - T82h is the control: a signed `s3api --range` read after the same overwrite was never clamped, so it passes on
#     3.0.6 and on the tip. If T82h fails, the fixture is wrong and the other lines say nothing.
#   Each line reads the response the client got: the status, Content-Range, length, ETag and the body's sha256
#   against the new version's bytes. The status of an s3api GET is the one urllib3 logs under --debug.
# FIXED LINE COUNT: eight (T82a-T82h) in every state.
# RUN ALONE: DV_ONLY_GROUP=T82 bash deployment-verification.sh
T82_PROXY="${T82_PROXY:-${DV_P1}}"
T82_DIRECT="${DV_DIRECT_EP}"
T82_DIR="${WORKDIR}/t82"
T82_OLD=4194304
T82_COVER=1048576
mkdir -p "$T82_DIR"
declare -A T82_NEW_SIZE=([a]=6291456 [b]=3145728 [c]=4194304 [d]=6291456 [e]=6291456 [f]=6291456 [g]=6291456 [h]=6291456)
declare -A T82_SETUP=()
declare -A T82_ETAG=()
t82_direct() {
    env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy \
        aws "$@" --endpoint-url "$T82_DIRECT" --region "${DV_S3_REGION}" --no-cli-pager
}
t82_pinned() {
    HTTP_PROXY="$(dv_px "${T82_PROXY}")" HTTPS_PROXY="$(dv_px "${T82_PROXY}")" NO_PROXY="169.254.169.254" \
        aws "$@" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --no-cli-pager
}
# t82_slice_sha FILE START LEN: sha256 of LEN bytes of FILE from START.
t82_slice_sha() {
    tail -c +$(( $2 + 1 )) "$1" 2>/dev/null | head -c "$3" | sha256sum | cut -d' ' -f1
}
t82_key() { dv_key "t82/${1}.bin"; }
# Setup: seed every key's old version, cache a quarter of it (or, for g, write it through the proxy), then
# wait for each .meta before overwriting anything, so every overwrite lands on a key with cached state.
for t82_k in a b c d e f g h; do
    head -c "$T82_OLD" /dev/urandom > "${T82_DIR}/${t82_k}-old.bin"
    head -c "${T82_NEW_SIZE[$t82_k]}" /dev/urandom > "${T82_DIR}/${t82_k}-new.bin"
    T82_SETUP[$t82_k]=ok
    if [[ "$t82_k" == g ]]; then
        if ! t82_pinned s3api put-object --bucket "$BUCKET" --key "$(dv_key t82/g.bin)" --body "${T82_DIR}/g-old.bin" >/dev/null 2>"${T82_DIR}/g-seed.err"; then
            T82_SETUP[g]="the write-through PUT of the old version through ${T82_PROXY} failed: $(tr '\n' ' ' < "${T82_DIR}/g-seed.err" | cut -c1-160)"
        fi
        continue
    fi
    if ! t82_direct s3api put-object --bucket "$BUCKET" --key "$(dv_key "t82/${t82_k}.bin")" --body "${T82_DIR}/${t82_k}-old.bin" >/dev/null 2>"${T82_DIR}/${t82_k}-seed.err"; then
        T82_SETUP[$t82_k]="the direct seed PUT of the old version failed: $(tr '\n' ' ' < "${T82_DIR}/${t82_k}-seed.err" | cut -c1-160)"
        continue
    fi
    if ! t82_pinned s3api get-object --bucket "$BUCKET" --key "$(dv_key "t82/${t82_k}.bin")" --range "bytes=0-$(( T82_COVER - 1 ))" \
        "${T82_DIR}/${t82_k}-cover.bin" >/dev/null 2>"${T82_DIR}/${t82_k}-cover.err"; then
        T82_SETUP[$t82_k]="the signed ranged read that caches the first quarter failed: $(tr '\n' ' ' < "${T82_DIR}/${t82_k}-cover.err" | cut -c1-160)"
    fi
done
T82_CV="$(dv_cache_volume_why)"
for t82_k in a b c d e f g h; do
    [[ "${T82_SETUP[$t82_k]}" == ok ]] || continue
    # CV: marks a key whose cached old version cannot be confirmed because the cache volume cannot be read: NOT-RUN.
    if [[ -n "$T82_CV" ]]; then T82_SETUP[$t82_k]="CV:${T82_CV}"; continue; fi
    t82_w=$(dv_wait_meta "t82/${t82_k}.bin" 60)
    if [[ -z "${t82_w%%|*}" ]]; then
        T82_SETUP[$t82_k]="no .meta for $(t82_key "$t82_k") appeared within ${t82_w##*|} s of caching the old version, so nothing cached was there to go stale"
    fi
done
for t82_k in a b c d e f g h; do
    [[ "${T82_SETUP[$t82_k]}" == ok ]] || continue
    T82_ETAG[$t82_k]=$(t82_direct s3api put-object --bucket "$BUCKET" --key "$(dv_key "t82/${t82_k}.bin")" --body "${T82_DIR}/${t82_k}-new.bin" \
        --query ETag --output text 2>"${T82_DIR}/${t82_k}-over.err" | tr -d '"')
    if [[ -z "${T82_ETAG[$t82_k]}" || "${T82_ETAG[$t82_k]}" == None ]]; then
        T82_SETUP[$t82_k]="the direct overwrite PUT failed: $(tr '\n' ' ' < "${T82_DIR}/${t82_k}-over.err" | cut -c1-160)"
    fi
done
# t82_plain ID KEYLETTER LABEL: a plain s3api get-object (no Range) through the pinned proxy.
t82_plain() {
    local id="$1" k="$2" label="$3" key out err json rc status cr len etag sha want_sha new_len cut_sha
    if [[ "${T82_SETUP[$k]}" != ok ]]; then
        if [[ "${T82_SETUP[$k]}" == CV:* ]]; then
            notrun "${id}: ${T82_SETUP[$k]#CV:}, so no cached old version could be confirmed to go stale"
        else
            apparatus "${id}: SETUP: ${T82_SETUP[$k]}; the product verdict is UNKNOWN"
        fi
        return 0
    fi
    key=$(dv_key "t82/${k}.bin"); out="${T82_DIR}/${k}-got.bin"; err="${T82_DIR}/${k}-got.err"
    new_len=${T82_NEW_SIZE[$k]}
    json=$(t82_pinned s3api get-object --bucket "$BUCKET" --key "$key" "$out" --debug 2>"$err") && rc=0 || rc=$?
    if (( rc != 0 )); then
        fail "${id}: ${label}: get-object exited ${rc} after the overwrite: $(dv_err_text < "$err")"
        return 0
    fi
    status=$(grep -oE '"GET [^"]*" [0-9]{3}' "$err" | tail -1 | grep -oE '[0-9]{3}$')
    IFS='|' read -r cr etag <<< "$(echo "$json" | python3 -c "import json,sys; d=json.load(sys.stdin); print((d.get('ContentRange') or '-') + '|' + (d.get('ETag') or '-').strip('\"'))" 2>/dev/null)"
    len=$(wc -c < "$out" | tr -d ' ')
    sha=$(sha256sum < "$out" | cut -d' ' -f1)
    want_sha=$(sha256sum < "${T82_DIR}/${k}-new.bin" | cut -d' ' -f1)
    cut_sha=$(t82_slice_sha "${T82_DIR}/${k}-new.bin" 0 "$T82_OLD")
    local figures="status=${status:-unreadable} Content-Range=${cr:-unreadable} length=${len} (new ${new_len}, old ${T82_OLD}) ETag=${etag:-unreadable} (new ${T82_ETAG[$k]})"
    local snote=""
    [[ -z "$status" ]] && snote=" (no status line in the --debug log; read as 200 from the absent Content-Range)"
    if [[ "$sha" == "$want_sha" && "$len" == "$new_len" && "$cr" == "-" && "$etag" == "${T82_ETAG[$k]}" && ( "$status" == 200 || -z "$status" ) ]]; then
        pass "${id}: ${label}: a plain GET after the overwrite got the new version whole: ${figures}, body sha256 matches${snote}"
    elif [[ "$sha" == "$cut_sha" && "$len" == "$T82_OLD" && "$new_len" != "$T82_OLD" ]]; then
        fail "${id}: ${label}: TRUNCATED: the new version cut at the OLD length: ${figures} (the 412 Err arm re-minted bytes=0-$(( T82_OLD - 1 )))"
    else
        fail "${id}: ${label}: the plain GET after the overwrite is not the new version whole: ${figures}, body sha256 ${sha:0:16} (new ${want_sha:0:16})"
    fi
}
# t82_curl ID KEYLETTER RANGE START END LABEL: a presigned curl Range through the pinned proxy; START..END is the
# slice of the NEW version S3 answers for RANGE.
t82_curl() {
    local id="$1" k="$2" range="$3" start="$4" end="$5" label="$6" key url code cr len sha want_sha new_len want_cr
    if [[ "${T82_SETUP[$k]}" != ok ]]; then
        if [[ "${T82_SETUP[$k]}" == CV:* ]]; then
            notrun "${id}: ${T82_SETUP[$k]#CV:}, so no cached old version could be confirmed to go stale"
        else
            apparatus "${id}: SETUP: ${T82_SETUP[$k]}; the product verdict is UNKNOWN"
        fi
        return 0
    fi
    key=$(dv_key "t82/${k}.bin"); new_len=${T82_NEW_SIZE[$k]}
    url=$(aws s3 presign "s3://${BUCKET}/${key}" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 600 2>/dev/null)
    if [[ "$url" != http* ]]; then
        apparatus "${id}: could not presign ${key} ('${url%%\?*}'); the product verdict is UNKNOWN"
        return 0
    fi
    # curl -r takes the bare range ("a-b"); RANGE carries the "bytes=" unit for the messages.
    code=$(curl -sS --proxy "$(dv_px "${T82_PROXY}")" --connect-timeout 10 --max-time 120 -r "${range#bytes=}" \
        -D "${T82_DIR}/${k}-curl.hdr" -o "${T82_DIR}/${k}-curl.bin" -w '%{http_code}' "$url" 2>"${T82_DIR}/${k}-curl.err")
    cr=$(grep -i '^content-range:' "${T82_DIR}/${k}-curl.hdr" 2>/dev/null | tail -1 | cut -d' ' -f2- | tr -d '\r')
    len=$(wc -c < "${T82_DIR}/${k}-curl.bin" 2>/dev/null | tr -d ' ')
    sha=$(sha256sum < "${T82_DIR}/${k}-curl.bin" 2>/dev/null | cut -d' ' -f1)
    want_sha=$(t82_slice_sha "${T82_DIR}/${k}-new.bin" "$start" $(( end - start + 1 )))
    want_cr="bytes ${start}-${end}/${new_len}"
    if [[ "$code" == 206 && "$cr" == "$want_cr" && "$sha" == "$want_sha" ]]; then
        pass "${id}: ${label}: Range ${range} after the overwrite got 206 '${cr}' and the new version's bytes (${len} bytes, sha256 matches)"
    else
        fail "${id}: ${label}: Range ${range} after the overwrite got ${code:-no status} '${cr:-no Content-Range}' and ${len:-0} bytes (sha256 ${sha:0:16}); wanted 206 '${want_cr}' and sha256 ${want_sha:0:16}$( [[ "$cr" == */${T82_OLD} ]] && echo ' (the total is the OLD length: the Range was answered against the cached version)')"
    fi
}
t82_plain T82a a "grown 4 MiB to 6 MiB"
t82_plain T82b b "shrunk 4 MiB to 3 MiB"
t82_plain T82c c "same length 4 MiB, new bytes"
t82_curl T82d d "bytes=4000000-5000000" 4000000 5000000 "presigned, end past the old length"
t82_curl T82e e "bytes=3000000-" 3000000 6291455 "presigned, open-ended"
t82_curl T82f f "bytes=-1000" 6290456 6291455 "presigned, suffix"
t82_curl T82g g "bytes=4000000-4400000" 4000000 4400000 "presigned crossing range on a write-through entry"
# T82h: the signed control.
if [[ "${T82_SETUP[h]}" == CV:* ]]; then
    notrun "T82h: ${T82_SETUP[h]#CV:}, so no cached old version could be confirmed to go stale"
elif [[ "${T82_SETUP[h]}" != ok ]]; then
    apparatus "T82h: SETUP: ${T82_SETUP[h]}; the product verdict is UNKNOWN"
else
    T82H_JSON=$(t82_pinned s3api get-object --bucket "$BUCKET" --key "$(dv_key t82/h.bin)" --range "bytes=4000000-4400000" \
        "${T82_DIR}/h-got.bin" 2>"${T82_DIR}/h-got.err") && T82H_RC=0 || T82H_RC=$?
    T82H_CR=$(echo "$T82H_JSON" | python3 -c "import json,sys; print(json.load(sys.stdin).get('ContentRange') or '-')" 2>/dev/null)
    T82H_SHA=$(sha256sum < "${T82_DIR}/h-got.bin" 2>/dev/null | cut -d' ' -f1)
    T82H_WANT=$(t82_slice_sha "${T82_DIR}/h-new.bin" 4000000 400001)
    if (( T82H_RC == 0 )) && [[ "$T82H_CR" == "bytes 4000000-4400000/6291456" && "$T82H_SHA" == "$T82H_WANT" ]]; then
        pass "T82h: control: a signed s3api --range read after the overwrite got '${T82H_CR}' and the new version's bytes"
    else
        fail "T82h: control: a signed s3api --range read after the overwrite got exit ${T82H_RC}, Content-Range '${T82H_CR:-unreadable}', sha256 ${T82H_SHA:0:16} (wanted 'bytes 4000000-4400000/6291456', ${T82H_WANT:0:16}); the signed path was never clamped, so the fixture or the overwrite is wrong and T82a-g say nothing: $(tr '\n' ' ' < "${T82_DIR}/h-got.err" | cut -c1-160)"
    fi
fi
rm -rf "$T82_DIR"
# <<< GROUP T82
