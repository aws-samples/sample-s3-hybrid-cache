# >>> HELPERS STAGING (the run-scoped purge through the proxies: T80, T81 and the exit trap)
# stg_cleanup deletes every key under a run-scoped prefix through a proxy, so the proxies drop their cache entries,
# then purges every version and delete marker direct. A layer may add its own staging helpers in its lib/staging.sh,
# which is sourced after this file; stg_cleanup_on_exit calls its stg_release_holds when one is defined.
# STG_P2 and STG_P3 carry the purge's DELETEs and their retry; with fewer proxies listed they fall back to P1, which only
# repeats the retry through the same proxy. A verdict that compares proxies asks dv_need_proxies (T80c does).
STG_P1="${STG_P1:-${DV_P1}}"; STG_P2="${STG_P2:-${DV_P2}}"; STG_P3="${STG_P3:-${DV_P3}}"
STG_PAR="${STG_PAR:-16}"
stg_cleanup_on_exit() {
    local p
    declare -F stg_release_holds >/dev/null && stg_release_holds  # a layer's lock holders, before the purge
    if [[ -n "${STG_PURGE_PREFIXES:-}" ]]; then
        # The same cleanup the groups run on a normal exit: DELETE through the proxy (the cache entries go), then purge
        # every version and delete marker direct.
        for p in $STG_PURGE_PREFIXES; do
            stg_cleanup "$p" >/dev/null 2>&1 || true
        done
    fi
    return 0
}
stg_write_helpers() {
    cat > "${WORKDIR}/stg-del.sh" << 'STGDEL'
#!/usr/bin/env bash
# stg-del.sh BUCKET ENDPOINT PROXY KEY [FAILFILE] — a DELETE through one proxy (invalidates the cache entry).
# With FAILFILE, a failed DELETE appends "PROXY KEY" to it and its stderr is kept in FAILFILE.err (as stg-put.sh does).
# Each call's stderr goes to its own temp file and is appended only on failure, so FAILFILE.err holds real errors.
tmp_err=$(mktemp)
# run-scope: KEY is argv 4, a key stg-s3.py listed under a run-scoped prefix (stg_cleanup); this script runs in its own bash
if HTTP_PROXY="http://$3:${DV_PROXY_PORT:-80}" NO_PROXY="169.254.169.254,169.254.170.2" \
    aws s3api delete-object --bucket "$1" --key "$4" --endpoint-url "$2" >/dev/null 2>"$tmp_err" </dev/null; then
    :
elif [[ -n "${5:-}" ]]; then
    echo "$3 $4" >> "$5"
    { echo "== $3 $4"; cat "$tmp_err"; } >> "$5.err"
fi
rm -f "$tmp_err"
exit 0
STGDEL
    cat > "${WORKDIR}/stg-s3.py" << 'STGS3'
# stg-s3.py keys|purge PREFIX — DIRECT to S3. keys: each distinct key under PREFIX/ (every version and delete
# marker counts). purge: delete every version and delete marker under PREFIX/, print how many were deleted and
# how many entries a re-list still shows.
import sys
import boto3
mode, prefix = sys.argv[1], sys.argv[2] + "/"
import os
c = boto3.client("s3", region_name=os.environ["DV_S3_REGION"], endpoint_url=(sys.argv[4] if len(sys.argv) > 4 else os.environ["DV_DIRECT_EP"]))  # DIRECT (the private zones resolve the regional name to the proxies)
bucket = sys.argv[3]
def entries():
    out = []
    for page in c.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix):
        for e in (page.get("Versions") or []) + (page.get("DeleteMarkers") or []):
            # run-scope: the versions listed under PREFIX, argv 2, a run-scoped prefix (stg_cleanup)
            out.append({"Key": e["Key"], "VersionId": e["VersionId"]})
    return out
if mode == "keys":
    for k in sorted({e["Key"] for e in entries()}):
        print(k)
else:
    es = entries()
    n = 0
    for i in range(0, len(es), 1000):
        # run-scope: the versions listed under PREFIX, argv 2, a run-scoped prefix (stg_cleanup)
        r = c.delete_objects(Bucket=bucket, Delete={"Objects": es[i:i + 1000], "Quiet": True})
        n += len(es[i:i + 1000]) - len(r.get("Errors") or [])
    print("deleted=%d relisted=%d" % (n, len(entries())))
STGS3
}
# stg_cleanup PREFIX — DELETE every key under PREFIX/ through P2 (so the cache entries go), then purge every
# version and delete marker DIRECT. Prints "deleted=N relisted=M". A DELETE that failed is recorded
# with its stderr, retried through P3, and after the purge sent once more through P2 (S3 answers 204 for a missing key, so the
# proxy invalidates), then purged again; a .meta that still remains under the prefix is printed as a named RESIDUE line.
stg_cleanup() {
    local ep="${ACCT_DIRECT_EP:-${DV_DIRECT_EP}}" fl="${WORKDIR}/stg-del.fail" out out2="" k left="" r="" _ n1=0 n2=0
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "${WORKDIR}/stg-s3.py" keys "$1" "$BUCKET" "$ep" 2>/dev/null > "${WORKDIR}/stg-keys.txt" || true
    : > "$fl"; : > "$fl.err"
    xargs -P "$STG_PAR" -I{} bash "${WORKDIR}/stg-del.sh" "$BUCKET" "$ENDPOINT" "$STG_P2" "{}" "$fl" < "${WORKDIR}/stg-keys.txt" || true
    if [[ -s "$fl" ]]; then
        n1=$(wc -l < "$fl")
        mv "$fl" "$fl.1"; : > "$fl"
        while read -r _ k; do
            [[ -n "$k" ]] && bash "${WORKDIR}/stg-del.sh" "$BUCKET" "$ENDPOINT" "$STG_P3" "$k" "$fl"
        done < "$fl.1"
    fi
    out=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "${WORKDIR}/stg-s3.py" purge "$1" "$BUCKET" "$ep" 2>/dev/null || echo "deleted=? relisted=?")
    if [[ -s "$fl" ]]; then
        n2=$(wc -l < "$fl")
        mv "$fl" "$fl.2"; : > "$fl"
        while read -r _ k; do
            [[ -n "$k" ]] && bash "${WORKDIR}/stg-del.sh" "$BUCKET" "$ENDPOINT" "$STG_P2" "$k" "$fl"
        done < "$fl.2"
        out2=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "${WORKDIR}/stg-s3.py" purge "$1" "$BUCKET" "$ep" 2>/dev/null || echo "deleted=? relisted=?")
    fi
    echo "$out"
    [[ -n "$out2" ]] && echo "second purge after ${n2} key(s) failed their DELETE through ${STG_P3} too: ${out2}"
    if (( n1 > 0 )); then
        echo "DELETE failures through ${STG_P2}: ${n1}, still failing after the retry through ${STG_P3}: ${n2}; first errors: $(head -c 400 "$fl.err" 2>/dev/null | tr '\n' '|')"
    fi
    if [[ -d "${CACHE_DIR}/metadata/${BUCKET}" ]]; then
        for _ in 1 2 3 4 5; do
            left=$(find_cache_meta "$1")
            [[ -z "$left" ]] && break
            sleep 2
        done
        if [[ -n "$left" ]]; then
            echo "RESIDUE ${1}/: $(grep -c . <<< "$left") .meta file(s) remain after cleanup, key(s) $(head -3 <<< "$left" | xargs -n1 basename | tr '\n' ' '); the product verdict is unaffected (suite cleanup, not an assertion)"
        fi
    fi
    return 0
}
# <<< HELPERS STAGING
