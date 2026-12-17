# DV_GROUP=T68 DV_ORDER=0630 DV_LINES=10 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T68
DV_ORDER=0630
DV_LINES=10
if [[ " ${DV_LIBS_LOADED} " != *" dv "* ]]; then DV_LIBS_LOADED+=" dv"; [[ -f "${DV_ROOT}/lib/dv.sh" ]] && source "${DV_ROOT}/lib/dv.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/dv.sh" ]] && source "${DV_LAYER_DIR}/lib/dv.sh"; fi
# >>> GROUP T68 (selectable alone: DV_ONLY_GROUP=T68; the selector near the top evaluates HELPERS DV first)
# ── T68: a versioned read must not fill the unversioned key; a cold open-ended Range must not be stored as the whole object ──
#
# WHY. Two wrong-bytes serve paths a client can observe end to end (since fixed):
#   ARM 1. `GET ?versionId=V_old` carrying `Cache-Control: no-cache` used to be cached under the
#          object's UNVERSIONED key, so a later plain GET returned V_old's bytes. A request that
#          names a version is now forwarded to S3 and never cached.
#   ARM 2. On a key with no .meta, `Range: bytes=N-` used to be stored as the WHOLE object, so a
#          later `Range: bytes=0-99` returned the bytes at offset N. The cold request is now
#          forwarded uncached and the client gets S3's answer unchanged.
# The unsigned CompleteMultipartUpload fix is not here: no AWS client produces an unsigned or
# presigned completion, and the cargo test covers it.
#
# REQUEST SHAPE. `Cache-Control: no-cache` is an unsigned header the AWS CLI never adds, so the
# subject requests are curl over a PRESIGNED URL, pinned with `--proxy` (curl ignores uppercase
# HTTP_PROXY) and addressed as http://s3.<region>.amazonaws.com/... so the proxy sees the S3 Host.
# `aws s3 presign` has no --version-id, and appending versionId to a signed URL breaks the
# signature, so t68_presign (stdlib SigV4, query-string, UNSIGNED-PAYLOAD, signed header: host)
# signs versionId into the URL. T68a asserts the URL carries `versionId=`; a failure message
# prints the URL without its signature.
#
# PREDICATES (the defect is WRONG SERVED BYTES, so serving correct bytes is the verdict):
#   T68a  precondition: bucket versioning is Enabled, two versions with distinct ids exist, the
#         shared metadata tree is readable. Anything else is NOT-RUN naming the cause (an
#         operator step: aws s3api put-bucket-versioning ... Status=Enabled).
#   T68b  CONTROL: the same no-cache GET WITHOUT versionId is cached (.meta appears within 30 s),
#         so the bypass-header arm demonstrably stores and a proxy that caches nothing cannot
#         pass T68d.
#   T68c  the versioned no-cache GET returned V_old's bytes (all 'A') with that version id: the
#         client-visible response is unchanged by the fix.
#   T68d  THE PREDICATE: a plain `aws s3api get-object` through the proxy of the unversioned key
#         returns the CURRENT version's bytes (all 'B') and the current VersionId.
#   T68e  precondition: a 4 MiB key, byte i = (i % 251) * 3 % 256, uploaded DIRECT to S3 over
#         HTTPS (never through a proxy), has no .meta on shared storage. The key is unique to
#         this group; any earlier touch through a proxy would void it.
#   T68f  the cold `bytes=500-` response is 206 and equals fixture[500:] byte for byte.
#   T68g  SECONDARY, labelled: no .meta exists for the cold key 12 s after the open-ended read.
#         The fix is "not stored", but a build that stored it correctly would still serve correct
#         bytes, so T68h is the verdict and this line is an observation of the mechanism.
#   T68h  THE PREDICATE: a later `bytes=0-99` is 206 and equals fixture[0:100]. The fixture is
#         position-dependent, so a prefix read from offset 500 cannot match.
#   T68i  CONTROL: after T68h an ordinary range read DID create a .meta (within 30 s), so the
#         proxy caches ranges on this key and T68g's absence is not an artefact of a dead cache.
#         T68g is read BEFORE T68h for the same reason: T68h's own fill creates the .meta.
#
# WHAT WOULD MAKE A LINE PASS FOR THE WRONG REASON. T68d: the proxy caches nothing (T68b); the
# cache TTL elapsed (not in 1 s); a peer proxy answered (the read is pinned). T68h: the proxy
# stores nothing at all (T68i). T68g: the .meta lands later than 12 s (T68h/T68i then show it).
#
# RED SIDE (owed at the fleet window). Deploy a build from before the versioned-read fix to ONE
# proxy, run T68 with T68_PROXY set to that proxy's IP, then the fixed build.
# The same old build also serves T69's red side (it predates T69's fix too): one run, declared
# EXPECT_FAIL='T68d=OLD T68g=partial T68h=offset T69d=non-200'. The red run leaves the cold key's
# wrong-bytes entry (offset-500 bytes listed at 0, WITH a file identity, which the tip's pre-3.0.0
# heal does not recognise) on the volume; t68_cleanup_on_exit removes the S3 versions only, so the
# run notes remove that run's cache entries afterwards.
#   old build: T68d RED ("... was served the OLD version's bytes ..."), T68g RED (a .meta
#     exists for the cold key), T68h RED ("... returned the bytes at offset 500 ...").
#     T68a, T68b, T68c, T68e, T68f, T68i GREEN (they hold on both builds).
#   fixed build: all nine GREEN (T68a NOT-RUN if the bucket is unversioned).
# A red side with `grep -c 'query_params.contains_key("versionId")'` on the bypass-header arm
# absent and `partial_response_not_part` absent in the deployed source confirms the build.
#
# FIXED LINE COUNT: ten in EVERY state (pass, fail, NOT-RUN; T68a-T68i, then T68j, the cache-residue check after DELETEs through the proxy). Pinned proxy only. Placed after T65
# and before T46, which must stay last. Needs from the suite scope: BUCKET, RUN_ID, WORKDIR,
# CACHE_DIR, ENDPOINT, pass/fail/notrun, find_cache_meta, and python3, curl, cmp, aws (v2).
T68_PROXY="${T68_PROXY:-${DV_P1}}"
T68_PREFIX="$(dv_key t68-wrongbytes)"
t68_cleanup_on_exit() {
    # A versioned bucket keeps every version and delete marker after `aws s3 rm`, so remove each.
    local line k v
    aws s3api list-object-versions --bucket "$BUCKET" --prefix "${T68_PREFIX}/" \
        --endpoint-url "${DV_DIRECT_EP}" --output json 2>/dev/null \
      | python3 -c 'import json,sys
try:
    d=json.load(sys.stdin)
except Exception:
    d={}
for e in (d.get("Versions") or [])+(d.get("DeleteMarkers") or []):
    print(e["Key"]+"\t"+e["VersionId"])' 2>/dev/null \
      | while IFS=$'\t' read -r k v; do
            [[ -n "$k" && -n "$v" ]] || continue
            aws s3api delete-object --bucket "$BUCKET" --key "$(dv_scope "$k")" --version-id "$v" \
                --endpoint-url "${DV_DIRECT_EP}" >/dev/null 2>&1 || true
        done || true
    return 0
}
# t68_presign KEY [VERSION_ID] — prints an http:// presigned GET URL on the S3 Host, or nothing. The host is
# proxy.endpoint_url's authority as written, port included, which is also the Host header curl sends and signs.
t68_presign() {
    local key="$1" vid="${2:-}"
    aws configure export-credentials --format process 2>/dev/null \
      | T68_AUTHORITY="$(dv_url_authority "$ENDPOINT")" python3 "${WORKDIR}/t68-presign.py" "$BUCKET" "$key" "$vid" 2>/dev/null || true
}
# t68_wait_meta FRAGMENT SECONDS — prints the .meta path once it exists, else nothing.
t68_wait_meta() {
    local m="" n
    for n in $(seq 1 $(( $2 / 5 ))); do
        m=$(find_cache_meta "$1" | head -1)
        [[ -n "$m" ]] && break
        sleep 5
    done
    printf '%s' "$m"
}
# Request shape for a failure message: path and versionId only. The query also carries the
# credential, the session token and the signature, none of which belong in a suite log.
t68_strip_sig() {
    local v=""
    [[ "$1" =~ versionId=([^&]+) ]] && v="?versionId=${BASH_REMATCH[1]}"
    printf '%s%s (presigned, host-only SignedHeaders)' "${1%%\?*}" "$v"
}
t68_run() {
    local px="$(dv_px "${T68_PROXY}")"
    local k_ver="$(dv_key t68-wrongbytes/ver.bin)" k_ctl="$(dv_key t68-wrongbytes/ctl.bin)" k_cold="$(dv_key t68-wrongbytes/cold.bin)"
    local a_file="${WORKDIR}/t68-a.bin" b_file="${WORKDIR}/t68-b.bin" cold_src="${WORKDIR}/t68-cold-src.bin"
    local out_ctl="${WORKDIR}/t68-ctl.out" out_vc="${WORKDIR}/t68-vc.out" hdr_vc="${WORKDIR}/t68-vc.hdr"
    local out_plain="${WORKDIR}/t68-plain.out" out_f="${WORKDIR}/t68-f.out" out_h="${WORKDIR}/t68-h.out"
    local vstate="" v_old="" v_cur="" c_old="" c_cur="" url_ver="" url_ctl="" url_cold=""
    local ok_ctl=0 cause="" meta="" code="" plain_vid="" got_vid="" size=4194304
    local cold_meta_after="" i_meta="" f_ok=0

    cat > "${WORKDIR}/t68-presign.py" << 'T68PY'
import datetime, hashlib, hmac, json, sys, urllib.parse
bucket, key, vid = sys.argv[1], sys.argv[2], sys.argv[3]
c = json.load(sys.stdin)
import os
region, host, expires = os.environ["DV_S3_REGION"], os.environ["T68_AUTHORITY"], 600
now = datetime.datetime.now(datetime.timezone.utc)
amz, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
scope = "%s/%s/s3/aws4_request" % (day, region)
q = {"X-Amz-Algorithm": "AWS4-HMAC-SHA256",
     "X-Amz-Credential": "%s/%s" % (c["AccessKeyId"], scope),
     "X-Amz-Date": amz, "X-Amz-Expires": str(expires), "X-Amz-SignedHeaders": "host"}
if c.get("SessionToken"):
    q["X-Amz-Security-Token"] = c["SessionToken"]
if vid:
    q["versionId"] = vid
enc = lambda s: urllib.parse.quote(s, safe="-_.~")
qs = "&".join("%s=%s" % (enc(k), enc(v)) for k, v in sorted(q.items()))
path = "/" + bucket + "/" + urllib.parse.quote(key, safe="/-_.~")
canon = "\n".join(["GET", path, qs, "host:" + host + "\n", "host", "UNSIGNED-PAYLOAD"])
sts = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(canon.encode()).hexdigest()])
h = lambda k, m: hmac.new(k, m.encode(), hashlib.sha256).digest()
k = h(h(h(h(("AWS4" + c["SecretAccessKey"]).encode(), day), region), "s3"), "aws4_request")
sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
print("http://%s%s?%s&X-Amz-Signature=%s" % (host, path, qs, sig))
T68PY

    # ── Arm 1 setup: precondition (T68a) ──
    if [[ -n "$(dv_cache_volume_why)" ]]; then
        cause="$(dv_cache_volume_why), so 'no .meta' cannot be asserted"
    elif [[ ! -d "$CACHE_DIR/metadata/$BUCKET" ]]; then
        cause="the shared metadata tree ${CACHE_DIR}/metadata/${BUCKET} is not readable from this client, so 'no .meta' cannot be asserted"
    else
        vstate=$(aws s3api get-bucket-versioning --bucket "$BUCKET" --query Status --output text \
            --endpoint-url "${DV_DIRECT_EP}" 2>/dev/null || echo UNREADABLE)
        if [[ "$vstate" != "Enabled" ]]; then
            cause="bucket ${BUCKET} versioning is '${vstate}', not Enabled; an operator must run 'aws s3api put-bucket-versioning --bucket ${BUCKET} --versioning-configuration Status=Enabled'"
        fi
    fi
    if [[ -z "$cause" ]]; then
        head -c 1048576 /dev/zero | tr '\0' 'A' > "$a_file"
        head -c 1048576 /dev/zero | tr '\0' 'B' > "$b_file"
        v_old=$(aws s3api put-object --bucket "$BUCKET" --key "$k_ver" --body "$a_file" --query VersionId --output text \
            --endpoint-url "${DV_DIRECT_EP}" 2>/dev/null || echo NONE)
        v_cur=$(aws s3api put-object --bucket "$BUCKET" --key "$k_ver" --body "$b_file" --query VersionId --output text \
            --endpoint-url "${DV_DIRECT_EP}" 2>/dev/null || echo NONE)
        c_old=$(aws s3api put-object --bucket "$BUCKET" --key "$k_ctl" --body "$a_file" --query VersionId --output text \
            --endpoint-url "${DV_DIRECT_EP}" 2>/dev/null || echo NONE)
        c_cur=$(aws s3api put-object --bucket "$BUCKET" --key "$k_ctl" --body "$b_file" --query VersionId --output text \
            --endpoint-url "${DV_DIRECT_EP}" 2>/dev/null || echo NONE)
        if [[ -z "$v_old" || "$v_old" == "NONE" || "$v_old" == "None" || -z "$v_cur" || "$v_cur" == "NONE" || "$v_cur" == "None" \
              || "$v_old" == "$v_cur" || "$c_cur" == "NONE" || "$c_cur" == "None" ]]; then
            cause="the direct PUTs did not return two distinct version ids (old='${v_old}' current='${v_cur}' control='${c_cur}')"
        else
            url_ver=$(t68_presign "$k_ver" "$v_old")
            url_ctl=$(t68_presign "$k_ctl" "")
            if [[ -z "$url_ver" || -z "$url_ctl" ]]; then
                cause="the presigned URLs could not be built (aws configure export-credentials or python3 failed)"
            elif [[ "$url_ver" != *"versionId=${v_old}"* ]]; then
                cause="the presigned URL does not carry versionId=${v_old}: $(t68_strip_sig "$url_ver")"
            fi
        fi
    fi
    if [[ -n "$cause" ]]; then
        notrun "T68a: PRECONDITION MISSING — ${cause}"
        notrun "T68b: not run, no versioned-read precondition (see T68a)"
        notrun "T68c: not run, no versioned-read precondition (see T68a)"
        notrun "T68d: not run, no versioned-read precondition (see T68a)"
    else
        pass "T68a: bucket versioning is Enabled and ${k_ver} has two versions (old ${v_old}, current ${v_cur}); the presigned URL carries versionId"
        # T68b — control: the same no-cache GET without versionId is cached.
        code=$(curl -s --proxy "$px" --connect-timeout 10 --max-time 60 -H 'Cache-Control: no-cache' \
            -o "$out_ctl" -w '%{http_code}' "$url_ctl" 2>/dev/null || true)
        meta=$(t68_wait_meta "t68-wrongbytes/ctl.bin" 30)
        if [[ "$code" == "200" && -n "$meta" ]] && cmp -s "$out_ctl" "$b_file"; then
            ok_ctl=1
            pass "T68b: control, a no-cache GET without versionId returned the current bytes and was cached (.meta present), so the bypass-header arm stores"
        else
            fail "T68b: control, a no-cache GET without versionId should be 200 with current bytes and leave a .meta within 30s (http=${code}, meta='${meta:-none}', request $(t68_strip_sig "$url_ctl")); the apparatus cannot show a refusal to cache means anything, so T68d is not run"
        fi
        # T68c — the versioned no-cache read, client-visible response.
        code=$(curl -s --proxy "$px" --connect-timeout 10 --max-time 60 -H 'Cache-Control: no-cache' \
            -D "$hdr_vc" -o "$out_vc" -w '%{http_code}' "$url_ver" 2>/dev/null || true)
        got_vid=$(tr -d '\r' < "$hdr_vc" 2>/dev/null | awk 'BEGIN{IGNORECASE=1} /^x-amz-version-id:/{print $2; exit}')
        if [[ "$code" == "200" && "${got_vid:-none}" == "$v_old" ]] && cmp -s "$out_vc" "$a_file"; then
            pass "T68c: the versioned no-cache GET returned version ${v_old}'s bytes (all 'A') with that x-amz-version-id"
        else
            fail "T68c: the versioned no-cache GET should be 200 with the OLD version's bytes and x-amz-version-id=${v_old} (http=${code}, version id='${got_vid:-none}', request $(t68_strip_sig "$url_ver"))"
        fi
        # T68d — the predicate.
        if [[ "$ok_ctl" != 1 ]]; then
            notrun "T68d: not run, the control (T68b) did not engage, so a pass would not distinguish a fix from a proxy that caches nothing"
        else
            # Settle wait. On a build that caches the versioned read under the unversioned key the fill is
            # committed in a background task after the body has streamed, so a plain GET issued straight
            # away can miss and fetch the current object, which would make this line pass on the defective
            # binary. Wait (bounded, no result line) for the fill's .meta. On a fixed build nothing is
            # stored, so this runs to its bound and the plain GET below is the verdict.
            leak_meta=$(t68_wait_meta "t68-wrongbytes/ver.bin" 20)
            plain_vid=$(HTTP_PROXY="$px" NO_PROXY="169.254.169.254" \
                aws s3api get-object --bucket "$BUCKET" --key "$k_ver" --query VersionId --output text \
                --endpoint-url "$ENDPOINT" "$out_plain" 2>/dev/null || echo NONE)
            if cmp -s "$out_plain" "$b_file" && [[ "$plain_vid" == "$v_cur" ]]; then
                pass "T68d: after a versioned no-cache read, a plain GET of the unversioned key returned the CURRENT version's bytes (all 'B') and version ${v_cur} (unversioned-key .meta seen within 20s of the versioned read: '${leak_meta:-none}')"
            elif cmp -s "$out_plain" "$a_file"; then
                fail "T68d: a plain GET of ${k_ver} after the versioned read was served the OLD version's bytes (all 'A', version '${plain_vid}', current is ${v_cur}); the versioned response was cached under the unversioned key (.meta seen: '${leak_meta:-none}')"
            else
                fail "T68d: a plain GET of ${k_ver} after the versioned read returned neither version's bytes (version '${plain_vid}', $(stat -c %s "$out_plain" 2>/dev/null || echo none) bytes)"
            fi
        fi
    fi

    # ── Arm 2: cold open-ended Range ──
    cause=""
    python3 -c 'import sys;sys.stdout.buffer.write(bytes((i%251)*3%256 for i in range(4194304)))' > "$cold_src"
    if [[ -n "$(dv_cache_volume_why)" ]]; then
        cause="$(dv_cache_volume_why)"
    elif [[ ! -d "$CACHE_DIR/metadata/$BUCKET" ]]; then
        cause="the shared metadata tree ${CACHE_DIR}/metadata/${BUCKET} is not readable from this client"
    elif ! aws s3api put-object --bucket "$BUCKET" --key "$k_cold" --body "$cold_src" \
            --endpoint-url "${DV_DIRECT_EP}" >/dev/null 2>&1; then
        cause="the direct PUT of ${k_cold} failed"
    else
        meta=$(find_cache_meta "t68-wrongbytes/cold.bin" | head -1)
        url_cold=$(t68_presign "$k_cold" "")
        if [[ -n "$meta" ]]; then
            cause="a .meta already exists for ${k_cold} (${meta}), so the key is not cold"
        elif [[ -z "$url_cold" ]]; then
            cause="the presigned URL could not be built"
        fi
    fi
    if [[ -n "$cause" ]]; then
        notrun "T68e: PRECONDITION MISSING — ${cause}"
        notrun "T68f: not run, no cold-key precondition (see T68e)"
        notrun "T68g: not run, no cold-key precondition (see T68e)"
        notrun "T68h: not run, no cold-key precondition (see T68e)"
        notrun "T68i: not run, no cold-key precondition (see T68e)"
        return 0
    fi
    pass "T68e: ${k_cold} (4 MiB, position-dependent bytes) was uploaded direct to S3 and has no .meta on shared storage"
    code=$(curl -s --proxy "$px" --connect-timeout 10 --max-time 60 -r 500- \
        -o "$out_f" -w '%{http_code}' "$url_cold" 2>/dev/null || true)
    if [[ "$code" == "206" ]] && cmp -s "$out_f" <(tail -c +501 "$cold_src"); then
        f_ok=1
        pass "T68f: the cold bytes=500- read returned 206 and exactly fixture[500:] ($(( size - 500 )) bytes)"
    else
        fail "T68f: the cold bytes=500- read should be 206 with fixture[500:] (http=${code}, got $(stat -c %s "$out_f" 2>/dev/null || echo none) bytes, request $(t68_strip_sig "$url_cold"))"
    fi
    sleep 12
    cold_meta_after=$(find_cache_meta "t68-wrongbytes/cold.bin" | head -1)
    if [[ "$f_ok" != 1 ]]; then
        notrun "T68g: not run, the open-ended read (T68f) did not succeed, so an absent .meta would say nothing about storing"
    elif [[ -z "$cold_meta_after" ]]; then
        pass "T68g: secondary observation, no .meta exists for the cold key 12s after the open-ended read (it was not stored)"
    else
        fail "T68g: secondary observation, a .meta exists for the cold key 12s after the open-ended read (${cold_meta_after}); the partial response was stored. T68h is the verdict on whether the stored bytes are wrong"
    fi
    code=$(curl -s --proxy "$px" --connect-timeout 10 --max-time 60 -r 0-99 \
        -o "$out_h" -w '%{http_code}' "$url_cold" 2>/dev/null || true)
    if [[ "$code" == "206" ]] && cmp -s "$out_h" <(head -c 100 "$cold_src"); then
        pass "T68h: a later bytes=0-99 returned 206 and exactly fixture[0:100]"
    elif [[ "$code" == "206" ]] && cmp -s "$out_h" <(tail -c +501 "$cold_src" | head -c 100); then
        fail "T68h: a later bytes=0-99 was served the bytes at the object's offset 500 (the open-ended read was stored as the whole object)"
    else
        fail "T68h: a later bytes=0-99 should be 206 with fixture[0:100] (http=${code}, got $(stat -c %s "$out_h" 2>/dev/null || echo none) bytes)"
    fi
    i_meta=$(t68_wait_meta "t68-wrongbytes/cold.bin" 30)
    if [[ -n "$i_meta" ]]; then
        pass "T68i: control, the ordinary bytes=0-99 read left a .meta, so this proxy caches ranges on the key"
    else
        fail "T68i: control, the ordinary bytes=0-99 read left no .meta within 30s, so T68g's absence may mean the cache is not writing; the apparatus verdict for T68g is UNKNOWN"
    fi
}
echo ""
echo "T68: a versioned read does not fill the unversioned key; a cold open-ended Range is not stored as the whole object"
echo "  GROUP_START_EPOCH T68 $(date +%s)"
T68_START_EPOCH=$(date +%s)
t68_run
T68_DEL_N=$(dv_delete_prefix_via_proxy "$T68_PROXY" "$T68_PREFIX")
t68_cleanup_on_exit
dv_residue_line T68j "t68-wrongbytes/" "$T68_DEL_N"
echo "  T68 elapsed: $(( $(date +%s) - T68_START_EPOCH ))s (no restart; bounded waits of at most 30s, 12s, 30s)"
# <<< GROUP T68
