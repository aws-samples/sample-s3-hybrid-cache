# >>> HELPERS T70: the core group T70's variables and helpers, shared with a layer's arm (e) group.
# Presigned URLs over S3's canonical URI, pinned reads through one proxy, the .meta wait, the /metrics reader,
# the direct seed and the version purge of t70/. Sourced once (DV_LIBS_LOADED) by each group that uses it.
T70_WRITER="${T70_WRITER:-${DV_P2}}"            # P2: takes every write; restarted in arm (e)
T70_READER="${T70_READER:-${DV_P3}}"            # P3
T70_READER2="${T70_READER2:-${DV_P1}}"         # P1
T70_PREFIX="$(dv_key t70)"
T70_SIZE=1048576
T70_DIRECT="${DV_DIRECT_EP}"
T70_S3_HOST="${DV_ENDPOINT_HOST}"
T70_VHOST="${BUCKET}.${DV_ENDPOINT_HOST}"
T70_BOUND="${T70_BOUND:-10}"            # s: metadata_cache.refresh_interval 5 s + request slack
T70_META_BOUND="${T70_META_BOUND:-40}"  # s: a fill reaches the .meta at the next consolidation
t70_cleanup_on_exit() {
    # A versioned bucket keeps every version and delete marker, so remove each, DIRECT.
    local k v
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api list-object-versions --bucket "$BUCKET" \
        --prefix "${T70_PREFIX}/" --endpoint-url "$T70_DIRECT" --output json 2>/dev/null \
      | python3 -c 'import json,sys
try:
    d=json.load(sys.stdin)
except Exception:
    d={}
for e in (d.get("Versions") or [])+(d.get("DeleteMarkers") or []):
    print(e["Key"]+"\t"+e["VersionId"])' 2>/dev/null \
      | while IFS=$'\t' read -r k v; do
            [[ -n "$k" && -n "$v" ]] || continue
            HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api delete-object --bucket "$BUCKET" --key "$(dv_scope "$k")" \
                --version-id "$v" --endpoint-url "$T70_DIRECT" >/dev/null 2>&1 || true
        done || true
    return 0
}
t70_write_helpers() {
    cat > "${WORKDIR}/t70-presign.py" << 'T70PRESIGN'
# t70-presign.py SCHEME HOST CANON_PATH RAW_PATH METHOD < credentials (export-credentials JSON)
# SigV4 query signing over S3's canonical URI (its decoding of the path, re-encoded), sent
# under RAW_PATH: S3 recomputes the same canonical URI from any spelling of the key.
import datetime, hashlib, hmac, json, os, sys, urllib.parse
scheme, host, canon, raw, method = sys.argv[1:6]
c = json.load(sys.stdin)
region = os.environ["DV_S3_REGION"]
now = datetime.datetime.now(datetime.timezone.utc)
amz, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
scope = "%s/%s/s3/aws4_request" % (day, region)
q = {"X-Amz-Algorithm": "AWS4-HMAC-SHA256", "X-Amz-Credential": "%s/%s" % (c["AccessKeyId"], scope),
     "X-Amz-Date": amz, "X-Amz-Expires": "1800", "X-Amz-SignedHeaders": "host"}
if c.get("SessionToken"):
    q["X-Amz-Security-Token"] = c["SessionToken"]
enc = lambda s: urllib.parse.quote(s, safe="-_.~")
qs = "&".join("%s=%s" % (enc(k), enc(v)) for k, v in sorted(q.items()))
creq = "\n".join([method, canon, qs, "host:" + host, "", "host", "UNSIGNED-PAYLOAD"])
sts = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(creq.encode()).hexdigest()])
k = ("AWS4" + c["SecretAccessKey"]).encode()
for part in (day, region, "s3", "aws4_request"):
    k = hmac.new(k, part.encode(), hashlib.sha256).digest()
print("%s://%s%s?%s&X-Amz-Signature=%s" % (scheme, host, raw, qs,
      hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()))
T70PRESIGN
    cat > "${WORKDIR}/t70-form.py" << 'T70FORM'
# t70-form.py ENDPOINT BUCKET KEY OUT — a browser form POST policy, as T42 builds it.
import os, shlex, sys
import boto3
from botocore.config import Config
endpoint, bucket, key, out = sys.argv[1:5]
client = boto3.client("s3", region_name=os.environ["DV_S3_REGION"], endpoint_url=endpoint,
                      config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
# run-scope: key is argv 3, the caller's $(dv_key t70/...) key; a Python heredoc cannot call dv_key
post = client.generate_presigned_post(Bucket=bucket, Key=key, ExpiresIn=1800)
with open(out, "w", encoding="utf-8") as f:
    f.write("T70_POST_URL=%s\n" % shlex.quote(post["url"]))
    f.write("T70_POST_FORM=(")
    for name, value in post["fields"].items():
        f.write(" -F " + shlex.quote("%s=%s" % (name, value)))
    f.write(")\n")
T70FORM
}
# t70_url SCHEME HOST CANON RAW METHOD — a presigned URL, or nothing.
t70_url() {
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws configure export-credentials --format process 2>/dev/null \
      | python3 "${WORKDIR}/t70-presign.py" "$1" "$2" "$3" "$4" "$5" 2>/dev/null || true
}
# t70_s3url RELKEY_CANON — path-style URL on the S3 host for a key with only unreserved bytes.
t70_s3url() { t70_url http "$T70_S3_HOST" "/${BUCKET}/$1" "/${BUCKET}/$1" GET; }
t70_directurl() { t70_url https "${DV_DIRECT_HOST}" "/${BUCKET}/$1" "/${BUCKET}/$1" GET; }
# t70_get PROXY URL OUT — status code through the pinned proxy ("000" when nothing answered).
t70_get() {
    rm -f "$3"
    curl -sS --path-as-is --connect-timeout 5 --max-time 30 --proxy "$(dv_px "$1")" \
        -o "$3" -w '%{http_code}' "$2" 2>/dev/null || true
}
t70_get_direct() {
    rm -f "$2"
    curl -sS --path-as-is --noproxy '*' --connect-timeout 5 --max-time 30 \
        -o "$2" -w '%{http_code}' "$1" 2>/dev/null || true
}
# t70_body FILE — A, B, EMPTY or OTHER (by content against the two fixtures).
t70_body() {
    if [[ ! -s "$1" ]]; then echo EMPTY
    elif cmp -s "$1" "${WORKDIR}/t70-A.bin"; then echo A
    elif cmp -s "$1" "${WORKDIR}/t70-B.bin"; then echo B
    else echo OTHER; fi
}
# t70_read_ctl PROXY URL LABEL — as t70_read, and records curl's exit status and stderr beside the
# status code. Any non-zero curl exit appends " LABEL: status N, curl exit N (kind): stderr" to ${WORKDIR}/t70-ctl-why, so a
# connect failure, a reset and a timeout read differently. The shell's $? is the portable form of
# curl's %{exitcode} write-out variable (curl 7.75+ only).
t70_read_ctl() {
    local code rc err kind
    rm -f "${WORKDIR}/t70-read.out"
    err=$(curl -sS --path-as-is --connect-timeout 5 --max-time 30 --proxy "$(dv_px "$1")" \
        -o "${WORKDIR}/t70-read.out" -w '%{http_code}' "$2" 2>&1 >"${WORKDIR}/t70-ctl.code"); rc=$?
    code=$(cat "${WORKDIR}/t70-ctl.code" 2>/dev/null || true)
    if [[ "${code:-000}" == 000 || "$rc" != 0 ]]; then
        case "$rc" in
            0) kind="no status written" ;; 18) kind="partial body" ;; 6) kind="DNS failure" ;; 7) kind="connect failed" ;;
            28) kind="timeout" ;; 52) kind="empty reply" ;; 56) kind="connection reset or receive failure" ;;
            35|60) kind="TLS failure" ;; *) kind="other" ;;
        esac
        echo " $3: status ${code:-000}, curl exit ${rc} (${kind}): ${err//$'\n'/ }" >> "${WORKDIR}/t70-ctl-why"
    fi
    echo "${code:-000}:$(t70_body "${WORKDIR}/t70-read.out")"
}
# t70_read PROXY URL — "<code>:<body>" of one pinned GET.
t70_read() {
    local code
    code=$(t70_get "$1" "$2" "${WORKDIR}/t70-read.out")
    echo "${code:-000}:$(t70_body "${WORKDIR}/t70-read.out")"
}
t70_read_direct() {
    local code
    code=$(t70_get_direct "$1" "${WORKDIR}/t70-read.out")
    echo "${code:-000}:$(t70_body "${WORKDIR}/t70-read.out")"
}
t70_ms() { date +%s%3N; }
# t70_wait PROXY URL WANT BOUND [ACK_MS] — poll a pinned GET every 0.5 s until it reads WANT
# ("200:B" or a bare "404"). BOUND seconds are counted from ACK_MS, the millisecond the write was
# acknowledged (default: this call's start), so the waits that follow one write share ONE deadline
# and a slow first reader cannot extend a later reader's bound. Prints "OK <ms>ms first=<reading>"
# when WANT is read within the bound, "LATE <ms>ms first=<reading>" when it is read after it, and
# "TIMEOUT <ms>ms last=<reading> first=<reading>" when it never is; <ms> counts from ACK_MS.
# Waits on the predicate itself, never on "stopped changing". A wait entered after the deadline
# still takes one reading, so a late call reports LATE or TIMEOUT rather than hanging.
t70_wait() {
    local start now r first="" base
    start=$(t70_ms)
    base="${5:-$start}"
    while true; do
        r=$(t70_read "$1" "$2")
        [[ -n "$first" ]] || first="$r"
        now=$(t70_ms)
        if [[ "$r" == "$3" || ( "$3" == "404" && "${r%%:*}" == "404" ) ]]; then
            if (( now - base > $4 * 1000 )); then
                echo "LATE $((now - base))ms first=${first}"
            else
                echo "OK $((now - base))ms first=${first}"
            fi
            return 0
        fi
        if (( now - base >= $4 * 1000 )); then
            echo "TIMEOUT $((now - base))ms last=${r} first=${first}"
            return 0
        fi
        sleep 0.5
    done
}
# t70_metric HOST FIELD — json['cache'][FIELD] from the proxy's own /metrics, or UNREADABLE.
t70_metric() {
    metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${1}")" 2>/dev/null \
        | python3 -c "
import sys, json
try:
    print(int(json.load(sys.stdin)['cache'][sys.argv[1]]))
except Exception:
    print('UNREADABLE')
" "$2" 2>/dev/null || echo UNREADABLE)"
}
# t70_bypass HOST — cache.cache_bypasses_by_reason['write_stamp_pending'] (absent reads 0, which
# is that map's own encoding of "never recorded"), or UNREADABLE.
t70_bypass() {
    metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${1}")" 2>/dev/null \
        | python3 -c "
import sys, json
try:
    print(int((json.load(sys.stdin)['cache'].get('cache_bypasses_by_reason') or {}).get('write_stamp_pending', 0)))
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)"
}
t70_num() { [[ "$1" =~ ^[0-9]+$ ]]; }
# t70_seed KEY FILE — PUT DIRECT to S3, which no proxy sees.
t70_seed() {
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$(dv_scope "$1")" \
        --body "$2" --endpoint-url "$T70_DIRECT" >/dev/null 2>&1
}
t70_delete_direct() {
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api delete-object --bucket "$BUCKET" --key "$(dv_scope "$1")" \
        --endpoint-url "$T70_DIRECT" >/dev/null 2>&1
}
# t70_meta_count FRAGMENT — the number of .meta files for this run under FRAGMENT.
t70_meta_count() {
    local n
    n=$(find_cache_meta "$1" | grep -c . || true)
    echo "${n:-0}"
}
# t70_wait_meta KEY... — waits until every object key has a .meta; prints OK or the missing ones. Each KEY is the object's
# whole key as its cache key spells it (dv_meta_seen looks that exact path up), never a prefix. One lookup per key per
# poll, never a walk of the bucket's tree.
t70_wait_meta() {
    local deadline missing f
    deadline=$(( $(date +%s) + T70_META_BOUND ))
    while true; do
        missing=""
        for f in "$@"; do
            [[ -n "$(dv_meta_seen "$f")" ]] || missing="${missing} ${f}"
        done
        [[ -z "$missing" ]] && { echo OK; return 0; }
        (( $(date +%s) >= deadline )) && { echo "MISSING${missing}"; return 0; }
        sleep 2
    done
}
# t70_emit VERDICT MSG — VERDICT is pass, fail, notrun or apparatus.
t70_emit() { "$1" "$2"; }
# <<< HELPERS T70
