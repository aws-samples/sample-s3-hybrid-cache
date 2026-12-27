# Run scope, write ledger, delete guard, cleanup on every exit path, and the leftovers line
# Sourced by run.sh after the configuration is read, so DV_S3_*,
# DV_TAG_BUCKETS, BUCKET, RUN_ID and WORKDIR are set.
#
# THE RUN SCOPE is s3://<s3.bucket>/<RUN_ID>/, RUN_ID being <s3.prefix>-<epoch> (the dvtest-<epoch>
# shape the groups and the dry run's masks read). dv_key FRAGMENT is the one key builder: it returns
# <RUN_ID>/<FRAGMENT>. This file is the only place in the core that builds an s3:// URL or passes
# --key by hand; the static gate's suite-run-scope check reports any other site.
#
# THE LEDGER, ${WORKDIR}/ledger, has one tab-separated line per write a helper made, appended BEFORE
# the write: s3obj BUCKET KEY, file PATH, rules_backup PATH BACKUP, rules_absent PATH. Cleanup reads
# it once and walks it in reverse.
#
# THE DELETE GUARD. dv_s3_delete refuses a key outside <RUN_ID>/ or a bucket the configuration does
# not declare; dv_file_delete refuses a path outside ${WORKDIR} that the ledger does not list. A
# refusal prints one "delete guard: REFUSED" line (not an outcome line), is never retried, and is
# listed on the Leftovers line. The guard refuses the ledger entry and the delete; it cannot stop the
# write itself, which the group makes. So an out-of-scope object a group writes stays where it was
# written: the Leftovers line says whether it is present, and any refusal makes the exit code at least
# 1 (lib/results.sh), with or without --strict. Only the static gate's suite-run-scope check stops such
# a write before it ships.
#
# SIGNALS DURING CLEANUP. dv_cleanup holds INT, TERM and HUP from its first line until dv_leftovers has
# printed: a signal then is recorded (dv_defer_signal), cleanup finishes, and dv_leftovers exits with the
# first signal's code. The cache_rules.json restore also runs before the run-scope purge, the one long
# step, so even a SIGKILL during the purge leaves the customer's rules file restored.
DV_LEDGER="${WORKDIR}/ledger"
DV_GUARD_REFUSED=()
DV_CLEANED=0
DV_LEFTOVERS_DONE=0
DV_LEFTOVER_N=0
DV_REFUSED_N=0
DV_SIG_PENDING=""
DV_LEDGER_LINES=()
: > "$DV_LEDGER"
dv_key() { printf '%s/%s' "$RUN_ID" "${1#/}"; }
# dv_scope KEY — KEY unchanged when it lies inside the run scope (<RUN_ID>/...): for a helper that is handed a key by its
# caller, or reads one from a listing, where the key's origin in dv_key is out of the static check's sight. Any
# other key is refused: a "run scope: REFUSED" line goes to stderr, the key is listed on the Leftovers line (so the exit
# code is at least 1), and the call names <RUN_ID>/dv-scope-refused instead, so a write lands inside the run scope and
# the purge removes it. The static gate's suite-run-scope check accepts a key that comes from $(dv_scope ...).
dv_scope() {
    if [[ "$1" == "${RUN_ID}/"?* && "$1" != *"/../"* && "$1" != *"/.." ]]; then printf '%s' "$1"; return 0; fi
    echo "  run scope: REFUSED key '${1}': outside ${RUN_ID}/; the request names ${RUN_ID}/dv-scope-refused instead" >&2
    printf '%s\n' "$1" >> "${WORKDIR}/scope-refused" 2>/dev/null || true
    printf '%s/dv-scope-refused' "$RUN_ID"
}
# dv_seed_absent FIELD — why the seed object s3.FIELD (seed_object or copy_seed_object) cannot be read, or nothing. A seed
# exists in s3.bucket before the run, outside any run scope; the suite reads it and never writes it. Names the field
# when it is unset, and the key when a direct HEAD answers 404. Any other HEAD failure prints nothing, so the group's own
# read reports it.
dv_seed_absent() {
    local v out
    if [[ "$1" == seed_object ]]; then v="${DV_S3_SEED_OBJECT:-}"; else v="${DV_S3_COPY_SEED_OBJECT:-}"; fi
    [[ -n "$v" ]] || { echo "s3.${1} is not set in ${DV_CONFIG_PATH} (the key of an object that exists in s3.bucket before the run)"; return 0; }
    out=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$BUCKET" --key "$v" \
        --endpoint-url "$(dv_direct_ep "$DV_S3_REGION")" --region "$DV_S3_REGION" --no-cli-pager 2>&1 >/dev/null) && return 0
    case "$out" in
        *"(404)"*|*NoSuchKey*|*"Not Found"*)
            echo "s3.${1} ${v} does not exist in s3://${BUCKET}; put the object there before the run (the suite reads it and never writes it)" ;;
    esac
    return 0
}
# dv_direct_ep REGION — the direct (proxy-bypassing) endpoint for a bucket in REGION: s3.direct_endpoint_url
# with its region replaced when it is an AWS regional name (s3. or s3.dualstack.), otherwise the URL as written.
dv_direct_ep() {
    local ep="$DV_S3_DIRECT_ENDPOINT_URL" r="$DV_S3_REGION"
    if [[ "$ep" == "https://s3.${r}.amazonaws.com" || "$ep" == "https://s3.dualstack.${r}.amazonaws.com" ]]; then
        printf '%s' "${ep/.${r}./.${1}.}"
    else
        printf '%s' "$ep"
    fi
}
# dv_bucket_region BUCKET — the region the configuration declares for BUCKET, or nothing.
dv_bucket_region() {
    local br
    for br in $DV_TAG_BUCKETS; do [[ "${br%@*}" == "$1" ]] && { printf '%s' "${br#*@}"; return 0; }; done
    return 1
}
# dv_guard_s3 BUCKET KEY ACTION — 0 when KEY is inside the run scope and BUCKET is declared; else prints the refusal.
dv_guard_s3() {
    local b="$1" k="$2"
    if dv_bucket_region "$b" >/dev/null && [[ "$k" == "${RUN_ID}/"?* && "$k" != *"/../"* && "$k" != *"/.." ]]; then
        return 0
    fi
    if [[ "$3" == write ]]; then
        echo "  delete guard: REFUSED the ledger entry for s3://${b}/${k}: outside the run scope s3://<declared bucket>/${RUN_ID}/. The guard does not stop the write; if the group makes it, the object stays in S3 and cleanup refuses to delete it"
    else
        echo "  delete guard: REFUSED ${3} of s3://${b}/${k}: outside the run scope s3://<declared bucket>/${RUN_ID}/; the object, if it was written, is left in place"
    fi
    DV_GUARD_REFUSED+=("s3://${b}/${k}")
    return 1
}
# dv_ledger_add KIND FIELD... — record a write before making it. An s3obj outside the run scope is refused here.
dv_ledger_add() {
    local kind="$1"; shift
    case "$kind" in
        s3obj) [[ $# -eq 2 ]] && dv_guard_s3 "$1" "$2" write || return 1 ;;
        file|rules_absent) [[ $# -eq 1 && "$1" == /* ]] || { echo "  write ledger: ${kind} needs one absolute path"; return 1; } ;;
        rules_backup) [[ $# -eq 2 ]] || return 1 ;;
        *) echo "  write ledger: unknown entry kind ${kind}"; return 1 ;;
    esac
    local IFS=$'\t'
    printf '%s\t%s\n' "$kind" "$*" >> "$DV_LEDGER"
}
dv_s3_delete() {
    local b="$1" k="$2" r
    dv_guard_s3 "$b" "$k" delete || return 1
    r="$(dv_bucket_region "$b")"
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api delete-object --bucket "$b" --key "$k" \
        --endpoint-url "$(dv_direct_ep "$r")" --region "$r" --no-cli-pager >/dev/null 2>&1
}
dv_file_delete() {
    local p="$1" l
    if [[ "$p" == "${WORKDIR}/"?* && "$p" != *"/../"* && "$p" != *"/.." ]]; then rm -rf "$p"; return; fi
    for l in "${DV_LEDGER_LINES[@]}"; do
        [[ "$l" == "file"$'\t'"$p" ]] && { rm -f "$p"; return; }
    done
    echo "  delete guard: REFUSED delete of ${p}: not under ${WORKDIR} and not a file the ledger lists"
    DV_GUARD_REFUSED+=("$p")
    return 1
}
# dv_rules_backup — before the first cache_rules group: back up an existing cache_rules.json, or record that there was none.
# When neither can be recorded (the file exists and cannot be copied, or the ledger refuses the entry), DV_RULES_UNBACKED
# holds the reason and run.sh's dv_kinds_missing prints every cache_rules group as NOT-RUN, so no group writes over a file
# the run could not put back.
DV_RULES_UNBACKED=""
dv_rules_backup() {
    local f="$CACHE_RULES_FILE" bk="${WORKDIR}/rules-backup/cache_rules.json"
    if [[ -f "$f" ]]; then
        mkdir -p "${WORKDIR}/rules-backup"
        if cp -p "$f" "$bk" && cmp -s "$f" "$bk" && dv_ledger_add rules_backup "$f" "$bk"; then
            echo "  cache_rules.json: ${f} existed before the run (sha256 $(sha256sum "$bk" | cut -c1-16)); backed up, restored at cleanup"
        else
            DV_RULES_UNBACKED="${f} existed before the run and could not be backed up, so no group may write it"
            echo "  cache_rules.json: ${f} exists and could not be backed up; every cache_rules group is NOT-RUN and the file is left as it is"
        fi
    elif ! dv_ledger_add rules_absent "$f"; then
        DV_RULES_UNBACKED="the run could not record that ${f} was absent, so cleanup could not tell a group's file from an operator's"
        echo "  cache_rules.json: the ledger refused the rules_absent entry for ${f}; every cache_rules group is NOT-RUN"
    fi
}
# dv_rules_state — cache_rules.json's state now: its sha256, "absent", or "unreadable". Nothing when cache_volume.path is
# not set.
dv_rules_state() {
    local h
    [[ -n "${CACHE_DIR:-}" ]] || return 0
    if [[ ! -e "$CACHE_RULES_FILE" ]]; then echo absent; return 0; fi
    h="$(sha256sum < "$CACHE_RULES_FILE" 2>/dev/null | cut -c1-64)"
    echo "${h:-unreadable}"
}
# dv_rules_record and dv_rules_check — an end-of-run check of cache_rules.json that shares nothing with the backup and
# restore: the state before the run, recorded before any group runs, against the state after cleanup. A difference is
# listed on the Leftovers line and makes the exit code at least 1, as a failed restore does.
DV_RULES_BEFORE=""
DV_RULES_DIFF=()
dv_rules_record() { DV_RULES_BEFORE="$(dv_rules_state)"; }
dv_rules_check() {
    local now
    [[ -n "$DV_RULES_BEFORE" ]] || return 0
    now="$(dv_rules_state)"
    [[ "$now" == "$DV_RULES_BEFORE" ]] && return 0
    echo "  cache_rules.json: FAILED the end-of-run check: ${CACHE_RULES_FILE} was ${DV_RULES_BEFORE} before the run and is ${now} after cleanup"
    DV_RULES_DIFF+=("${CACHE_RULES_FILE} was ${DV_RULES_BEFORE:0:16} before the run and is ${now:0:16} after it")
}
# dv_rules_have_backup — true when the run backed up a cache_rules.json that existed before it (dv_rules_backup).
dv_rules_have_backup() {
    [[ -f "$DV_LEDGER" ]] && grep -q "^rules_backup"$'\t' "$DV_LEDGER"
}
# dv_rules_reset GROUP — the end of every group that writes cache_rules.json: put back the file that existed
# before the run, byte-identical with its mode and owner (cp -p from the run's backup), or remove the group's file when
# there was none. The fleet reloads either within its ~60s staleness window. dv_rules_restore stays the backstop.
# It removes the file only when the ledger records that none existed before the run (rules_absent).
dv_rules_reset() {
    local kind p bk absent=0
    if [[ -f "$DV_LEDGER" ]]; then
        while IFS=$'\t' read -r kind p bk; do
            [[ "$kind" == rules_absent ]] && absent=1
            [[ "$kind" == rules_backup ]] || continue
            if cp -p "$bk" "$p" && cmp -s "$bk" "$p"; then
                T21_RULES_WRITTEN=false
                echo "  ${1}: restored ${p} byte-identical from the run's backup (sha256 $(sha256sum "$p" | cut -c1-16)); the fleet reloads it within ~60s."
                return 0
            fi
            echo "  ${1}: WARNING could not restore ${p} from ${bk}; cleanup retries at exit"
            return 1
        done < "$DV_LEDGER"
    fi
    if (( absent == 0 )); then
        echo "  ${1}: WARNING the ledger records neither a backup of ${CACHE_RULES_FILE} nor that it was absent before the run; the file is left in place"
        return 1
    fi
    if rm -f "$CACHE_RULES_FILE" 2>/dev/null; then
        T21_RULES_WRITTEN=false
        echo "  ${1}: removed ${CACHE_RULES_FILE}; fleet restores default rules within ~60s."
        return 0
    fi
    echo "  ${1}: WARNING could not remove ${CACHE_RULES_FILE}; cleanup retries at exit"
    return 1
}
dv_rules_restore() {
    local l kind p bk
    for l in "${DV_LEDGER_LINES[@]}"; do
        IFS=$'\t' read -r kind p bk <<< "$l"
        case "$kind" in
            rules_backup)
                if cp -p "$bk" "$p" && cmp -s "$bk" "$p"; then
                    echo "  cache_rules.json: restored ${p} byte-identical from the run's backup (sha256 $(sha256sum "$p" | cut -c1-16))"
                else
                    echo "  cache_rules.json: WARNING could not restore ${p} from ${bk}"
                    DV_GUARD_REFUSED+=("restore of ${p}")
                fi
                return 0 ;;
            rules_absent)
                if [[ -f "$p" ]]; then
                    rm -f "$p" 2>/dev/null \
                        && echo "  cache_rules.json: removed ${p}, which did not exist when the run started (the fleet returns to default rules after ~60s staleness window)" \
                        || { echo "  cache_rules.json: WARNING could not remove ${p}"; DV_GUARD_REFUSED+=("removal of ${p}"); }
                fi
                return 0 ;;
        esac
    done
    # No rules entry: no cache_rules group was enabled. Kept from the monolith: remove a file this run wrote.
    if [[ "${T21_RULES_WRITTEN:-false}" == "true" && -f "$CACHE_RULES_FILE" ]]; then
        rm -f "$CACHE_RULES_FILE" 2>/dev/null \
            && echo "  T21 cleanup: removed ${CACHE_RULES_FILE} (fleet returns to default rules after ~60s staleness window)" \
            || echo "  T21 cleanup: WARNING could not remove ${CACHE_RULES_FILE} — verify manually that no stray rule persists on the fleet"
    fi
}
# dv_purge_run_scope — DELETE the run scope through the proxy (so the proxies invalidate what they cached), then remove every
# version and delete marker under it direct. The proxy pass goes first: listed after a direct purge it would find nothing.
dv_purge_run_scope() {
    local i doc prev="" ep
    ep="$(dv_direct_ep "$DV_S3_REGION")"
    aws s3 rm "s3://${BUCKET}/${RUN_ID}/" --recursive --endpoint-url "$ENDPOINT" --quiet 2>/dev/null || true
    for (( i = 0; i < 200; i++ )); do
        doc=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api list-object-versions --bucket "$BUCKET" --prefix "${RUN_ID}/" \
            --max-items 1000 --endpoint-url "$ep" --region "$DV_S3_REGION" --output json --no-cli-pager 2>/dev/null \
            | python3 "${DV_ROOT}/lib/runscope.py" purge "${RUN_ID}/" 2>/dev/null) || break
        [[ -n "$doc" && "$doc" != "$prev" ]] || break
        prev="$doc"
        printf '%s' "$doc" > "${WORKDIR}/purge.json"
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api delete-objects --bucket "$BUCKET" --delete "file://${WORKDIR}/purge.json" \
            --endpoint-url "$ep" --region "$DV_S3_REGION" --output json --no-cli-pager >/dev/null 2>&1 || break
    done
}
# dv_bucket_versioned BUCKET REGION — "false" when GetBucketVersioning, direct, says versioning was never enabled on the
# bucket, else "true" (Enabled, Suspended, or unreadable: a bucket that may hold noncurrent versions and delete markers
# has them counted, never assumed away).
dv_bucket_versioned() {
    local st
    st=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api get-bucket-versioning --bucket "$1" --region "$2" \
        --endpoint-url "$(dv_direct_ep "$2")" --output json --no-cli-pager 2>/dev/null) || { echo true; return 0; }
    [[ "$st" == *'"Status"'* ]] && echo true || echo false
}
# dv_purge_scope_direct BUCKET REGION — remove every version and delete marker under the run scope in BUCKET, direct, for
# a group that writes outside s3.bucket (a delete there leaves both behind when the bucket is versioned).
dv_purge_scope_direct() {
    local i doc prev="" ep
    ep="$(dv_direct_ep "$2")"
    for (( i = 0; i < 20; i++ )); do
        doc=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api list-object-versions --bucket "$1" --prefix "${RUN_ID}/" \
            --max-items 1000 --endpoint-url "$ep" --region "$2" --output json --no-cli-pager 2>/dev/null \
            | python3 "${DV_ROOT}/lib/runscope.py" purge "${RUN_ID}/" 2>/dev/null) || break
        [[ -n "$doc" && "$doc" != "$prev" ]] || break
        prev="$doc"
        printf '%s' "$doc" > "${WORKDIR}/purge-direct.json"
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api delete-objects --bucket "$1" --delete "file://${WORKDIR}/purge-direct.json" \
            --endpoint-url "$ep" --region "$2" --output json --no-cli-pager >/dev/null 2>&1 || break
    done
}
# dv_defer_signal NAME CODE — the INT, TERM and HUP handler while cleanup runs: record the first signal, keep cleaning up.
dv_defer_signal() {
    [[ -n "$DV_SIG_PENDING" ]] || DV_SIG_PENDING="$1 $2"
    echo "  cleanup: SIG${1} received while cleaning up; cleanup continues and the run then exits ${DV_SIG_PENDING#* }"
}
# dv_cleanup — every exit path (normal exit before the Results line, EXIT, INT, TERM, HUP); runs once. Order: the groups'
# hooks, the ledger walk, the cache_rules.json restore, then the run-scope purge (S3 only, up to 200 list and delete rounds).
dv_cleanup() {
    [[ "$DV_CLEANED" == 1 ]] && return 0
    trap 'dv_defer_signal INT 130' INT
    trap 'dv_defer_signal TERM 143' TERM
    trap 'dv_defer_signal HUP 129' HUP
    DV_CLEANED=1
    local i kind a b
    [[ -f "$DV_LEDGER" ]] && mapfile -t DV_LEDGER_LINES < "$DV_LEDGER"
    echo ""
    echo "Cleanup: run scope s3://${BUCKET}/${RUN_ID}/, ${#DV_LEDGER_LINES[@]} ledger entries"
    dv_cleanup_groups
    for (( i = ${#DV_LEDGER_LINES[@]} - 1; i >= 0; i-- )); do
        IFS=$'\t' read -r kind a b <<< "${DV_LEDGER_LINES[$i]}"
        case "$kind" in
            s3obj) dv_s3_delete "$a" "$b" || true ;;
            file) dv_file_delete "$a" || true ;;
        esac
    done
    dv_rules_restore
    dv_purge_run_scope
    if [[ -s "${WORKDIR}/scope-refused" ]]; then  # keys dv_scope refused (in a subshell, so recorded in a file)
        while IFS= read -r a; do DV_GUARD_REFUSED+=("key ${a} (refused by dv_scope)"); done < <(sort -u "${WORKDIR}/scope-refused")
    fi
    rm -rf "$WORKDIR"
}
# dv_leftover_scopes — one line per place the run can have written objects, as KIND|WHERE|REGION|VERSIONED: every bucket the
# configuration declares (s3.bucket first, then buckets.*, mrap.bucket), and origins.s3_compatible_bucket on each S3-compatible server the
# groups use when its credentials are set.
dv_leftover_scopes() {
    local br hp
    for br in $DV_TAG_BUCKETS; do
        if [[ "${br%@*}" == "$BUCKET" ]]; then printf 's3|%s|%s|%s\n' "${br%@*}" "${br#*@}" "$DV_S3_VERSIONED"
        else printf 's3|%s|%s|%s\n' "${br%@*}" "${br#*@}" "$(dv_bucket_versioned "${br%@*}" "${br#*@}")"; fi
    done
    [[ -n "${MINIO_BUCKET:-}" && -z "$(dv_minio_creds_missing)" ]] || return 0
    [[ -n "${DV_ORIGINS_S3_COMPATIBLE_ENDPOINT:-}" ]] && printf 'minio|http://%s|-|false\n' "$(dv_hostport "$MINIO_IP" "$MINIO_PORT")"
    for hp in ${MINIO_TLS_ACCEPT:-} ${MINIO_TLS_REJECT:-}; do printf 'minio|https://%s|-|false\n' "$hp"; done
}
# dv_leftovers — the Leftovers line: what is still under the run scope in every bucket the run writes (direct listings, all
# versions of s3.bucket when versioned) and every ledgered file still present. Not an outcome line. Sets DV_LEFTOVER_N,
# which --strict turns into exit >= 1. An S3-compatible server answering NoSuchBucket holds nothing of the run's; any other
# failed listing makes the line UNREADABLE.
dv_leftovers() {
    [[ "$DV_LEFTOVERS_DONE" == 1 ]] && return 0
    DV_LEFTOVERS_DONE=1
    dv_rules_check
    local l kind p got o=0 v=0 bo bv sample files=0 flist=() err where r vers bad="" list=() tlsopt=()
    for l in "${DV_LEDGER_LINES[@]}"; do
        IFS=$'\t' read -r kind p _ <<< "$l"
        [[ "$kind" == file && -e "$p" ]] && { files=$(( files + 1 )); flist+=("$p"); }
    done
    err="$(mktemp "${TMPDIR:-/tmp}/dv-leftovers-XXXXXX")"
    while IFS='|' read -r kind where r vers; do
        [[ -n "$kind" ]] || continue
        if [[ "$kind" == s3 ]]; then
            got=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api list-object-versions --bucket "$where" --prefix "${RUN_ID}/" \
                --endpoint-url "$(dv_direct_ep "$r")" --region "$r" --output json --no-cli-pager 2>"$err" \
                | python3 "${DV_ROOT}/lib/runscope.py" count "${RUN_ID}/" "$vers") && [[ -n "$got" ]] \
                || { bad="s3://${where}/${RUN_ID}/"; break; }
        else
            tlsopt=(); if [[ "$where" == https:* ]]; then
                if [[ -n "${DV_ORIGINS_S3_COMPATIBLE_CA_BUNDLE:-}" ]]; then tlsopt=(--ca-bundle "$DV_ORIGINS_S3_COMPATIBLE_CA_BUNDLE")
                elif [[ "${DV_ORIGINS_S3_COMPATIBLE_SKIP_TLS_VERIFY:-false}" == true ]]; then tlsopt=(--no-verify-ssl); fi
            fi
            got=$(AWS_MAX_ATTEMPTS=1 AWS_ACCESS_KEY_ID="$MINIO_USER" AWS_SECRET_ACCESS_KEY="$MINIO_PASS" AWS_REGION="${MINIO_REGION}" \
                HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws --endpoint-url "$where" ${tlsopt[@]+"${tlsopt[@]}"} \
                --cli-connect-timeout 10 --cli-read-timeout 20 s3api list-object-versions --bucket "$MINIO_BUCKET" \
                --prefix "${RUN_ID}/" --output json --no-cli-pager 2>"$err" \
                | python3 "${DV_ROOT}/lib/runscope.py" count "${RUN_ID}/" false) && [[ -n "$got" ]]
            if [[ -z "$got" ]] && grep -q 'NoSuchBucket' "$err" 2>/dev/null; then continue; fi
            [[ -n "$got" ]] || { bad="${MINIO_BUCKET} on the S3-compatible server ${where}, under ${RUN_ID}/"; break; }
        fi
        read -r bo bv sample <<< "$got"
        [[ "$sample" == "-" ]] && sample=""
        o=$(( o + bo )); v=$(( v + bv ))
        if [[ "$kind" == s3 && "$where" == "$BUCKET" ]]; then
            [[ -n "$sample" ]] && list+=("$sample")
        elif (( bo + bv > 0 )); then
            [[ "$kind" == s3 ]] && list+=("s3://${where}: ${sample}") || list+=("${MINIO_BUCKET} on ${where}: ${sample}")
        fi
    done < <(dv_leftover_scopes)
    if [[ -z "$bad" ]]; then
        (( ${#flist[@]} )) && list+=("${flist[@]}")
        local refused=()
        (( ${#DV_GUARD_REFUSED[@]} )) && mapfile -t refused < <(printf '%s\n' "${DV_GUARD_REFUSED[@]}" | sort -u)
        if (( ${#refused[@]} )); then
            local rr rl=() rb rk rg
            for rr in "${refused[@]}"; do
                if [[ "$rr" == s3://*/* ]]; then
                    rb="${rr#s3://}"; rk="${rb#*/}"; rb="${rb%%/*}"; rg="$(dv_bucket_region "$rb" || printf '%s' "$DV_S3_REGION")"
                    if HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$rb" --key "$rk" \
                            --endpoint-url "$(dv_direct_ep "$rg")" --region "$rg" --no-cli-pager >/dev/null 2>&1; then
                        rl+=("${rr} (written, still present)")
                    else
                        rl+=("${rr} (not present)")
                    fi
                else
                    rl+=("$rr")
                fi
            done
            list+=("refused, outside the run scope and left in place: ${rl[*]}")
        fi
        (( ${#DV_RULES_DIFF[@]} )) && list+=("cache_rules.json not as it was before the run: ${DV_RULES_DIFF[*]}")
        DV_REFUSED_N=$(( ${#refused[@]} + ${#DV_RULES_DIFF[@]} ))
        DV_LEFTOVER_N=$(( o + v + files + DV_REFUSED_N ))
        echo "Leftovers: ${o} objects, ${v} versions, ${files} files ($( (( ${#list[@]} )) && (IFS=' '; echo "${list[*]}") || echo none))"
    else
        DV_LEFTOVER_N=1
        DV_REFUSED_N=$(( ${#DV_GUARD_REFUSED[@]} + ${#DV_RULES_DIFF[@]} ))
        echo "Leftovers: UNREADABLE (list-object-versions on ${bad} failed: $(grep -v -e '^[[:space:]]*$' -e InsecureRequestWarning -e 'warnings.warn' "$err" | head -c 200 | tr '\n' ' '); ${files} ledgered files remain)"
    fi
    rm -f "$err"
    # A signal held during cleanup (dv_defer_signal), or the one dv_on_signal is handling: exit with its code now.
    if [[ -n "$DV_SIG_PENDING" ]]; then
        echo "run interrupted by SIG${DV_SIG_PENDING% *}: cleanup finished, exit ${DV_SIG_PENDING#* }"
        exit "${DV_SIG_PENDING#* }"
    fi
}
# dv_on_signal NAME CODE — INT, TERM and HUP before cleanup has started: clean up, print the leftovers, exit 128+n. The EXIT
# trap then finds both done. Once cleanup has started, dv_cleanup's handlers (dv_defer_signal) take these signals instead.
dv_on_signal() {
    trap '' INT TERM HUP
    DV_SIG_PENDING="$1 $2"
    echo ""
    echo "run interrupted by SIG${1}: cleaning up before exit ${2}"
    dv_cleanup
    dv_leftovers
    exit "$2"
}
