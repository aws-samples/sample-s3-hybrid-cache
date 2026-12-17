# >>> HELPERS DV (shared by T68 and T70; DV_ONLY_GROUP=T68 or T70 evaluates this block first)
# dv_delete_prefix_via_proxy PROXY PREFIX — DELETE through PROXY every key with any version or delete marker under
# PREFIX/ (listed DIRECT), so the proxy invalidates the .meta and range files it cached for it. The EXIT trap's
# `aws s3 rm --recursive` lists through the proxy AFTER the S3 versions are purged, finds nothing, and sends no DELETE;
# that is how 18 cache entries of T68 and T70 survived earlier runs. Prints the number of keys deleted.
dv_delete_prefix_via_proxy() {
    local k n=0 lf="${WORKDIR}/dv-list.$$.json" le="${WORKDIR}/dv-list.$$.err"
    # A failed listing prints LISTFAIL:<error> (read as APPARATUS by dv_residue_line), not 0; it lists DIRECT (S3's own versions).
    if ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api list-object-versions --bucket "$BUCKET" --prefix "${2}/" \
        --endpoint-url "${ACCT_DIRECT_EP:-${DV_DIRECT_EP}}" --region "${DV_S3_REGION}" --output json > "$lf" 2> "$le"; then
        echo "LISTFAIL:$(head -c 300 "$le" 2>/dev/null | tr '\n|' '  ')"
        rm -f "$lf" "$le"
        return 0
    fi
    while IFS= read -r k; do
        [[ -n "$k" ]] || continue
        HTTP_PROXY="$(dv_px "${1}")" NO_PROXY="169.254.169.254,169.254.170.2" \
            aws s3api delete-object --bucket "$BUCKET" --key "$(dv_scope "$k")" --endpoint-url "$ENDPOINT" >/dev/null 2>&1 || true
        n=$(( n + 1 ))
    done < <(python3 -c 'import json,sys
try:
    d=json.load(open(sys.argv[1]))
except Exception:
    d={}
for k in sorted({e["Key"] for e in (d.get("Versions") or [])+(d.get("DeleteMarkers") or [])}):
    print(k)' "$lf" 2>/dev/null)
    rm -f "$lf" "$le"
    echo "$n"
}
# dv_cache_residue FRAGMENT — the cache files left for this run under FRAGMENT, classified, as one line
# "META BIN_OLDER BIN_NOT_OLDER BIN_NO_WTOK|SAMPLE", or UNREADABLE. META counts .meta files. The three BIN figures
# split the range files by their key's write-order marker {object}.wtok, which sits beside {object}.meta (src/cache.rs:6099
# write_marker_path); get_sharded_path (src/disk_cache.rs:10361) gives metadata/ and ranges/ the same {bucket}/{XX}/{YYY} directory,
# and {object}_{start}-{end}.bin strips to {object}, a hashed long-key name included (sanitize_object_key_for_filename, :10296).
# A file's time is the later of its ctime and mtime; the marker's is its mtime. Both are read from an opened descriptor (os.fstat after
# open), not by path, as the product reads them (predates_write_marker, open_final_file_metadata, src/disk_cache.rs): an open revalidates the
# NFS client's attribute cache, a stat by path may be answered from it. BIN_OLDER: strictly earlier than the marker.
# BIN_NOT_OLDER: at or after it. BIN_NO_WTOK: the key has no marker. SAMPLE names up to six files, the failing classes first, each
# with (file time - marker time) in ms. A file removed between the find and the open (the orphan rotation) is not counted;
# any other open failure of a .bin (EACCES, ESTALE, EMFILE) is counted as UNOPENABLE, the fifth figure, because its age is unknown and
# dropping it could only hide residue (the product treats a non-NotFound error as age unknown too).
dv_cache_residue() {
    [[ -d "$CACHE_DIR/metadata/$BUCKET" ]] || { echo UNREADABLE; return 0; }
    { find_cache_meta "$1" | sed 's/^/M /'; find_cache_bins "$1" | sed 's/^/B /'; } | python3 -c '
import os, re, sys
root = sys.argv[1]
meta = older = newer = nowtok = unopenable = 0
bad, good = [], []
for line in sys.stdin:
    kind, _, p = line.rstrip("\n").partition(" ")
    if not p:
        continue
    if kind == "M":
        meta += 1
        bad.append("meta:" + os.path.basename(p))
        continue
    try:
        with open(p, "rb") as fh:
            st = os.fstat(fh.fileno())
    except FileNotFoundError:
        continue
    except OSError as e:
        unopenable += 1
        bad.append("bin-unopenable:%s(errno %s)" % (os.path.basename(p), e.errno))
        continue
    t = max(st.st_ctime_ns, st.st_mtime_ns)
    rel = os.path.relpath(p, os.path.join(root, "ranges"))
    stem = re.sub(r"_[0-9]+-[0-9]+\.bin$", "", os.path.basename(rel))
    try:
        with open(os.path.join(root, "metadata", os.path.dirname(rel), stem + ".wtok"), "rb") as fh:
            wt = os.fstat(fh.fileno()).st_mtime_ns
    except OSError:
        nowtok += 1
        bad.append("bin-no-wtok:" + os.path.basename(p))
        continue
    if t < wt:
        older += 1
        good.append("bin-older:%s(%+dms)" % (os.path.basename(p), (t - wt) // 1000000))
    else:
        newer += 1
        bad.append("bin-not-older:%s(%+dms)" % (os.path.basename(p), (t - wt) // 1000000))
print("%d %d %d %d %d|%s" % (meta, older, newer, nowtok, unopenable, " ".join((bad + good)[:6])))
' "$CACHE_DIR" 2>/dev/null || echo UNREADABLE
}
# dv_residue_line ID FRAGMENT KEYS — emits the one cleanup-check line for FRAGMENT, polled for up to 20 s.
# FAIL on any .meta under FRAGMENT (every serve path needs one), on a .bin whose key has no .wtok (a DELETE
# that never stamped), and on a .bin not older than its key's .wtok (published at or after the DELETE's stamp). PASS otherwise; a
# .bin older than the stamp is named in the PASS text as left for the orphan rotation (src/orphan_reclaim.rs, 600 s age floor).
# THE PREDICATE MIRRORS TWO LINES. A fill renames its .bin visible under the key's slot lock only while its witness still holds the
#   marker (publish_range_fill_under_slot_lock_at, src/disk_cache.rs:5926 `fill_witness.holds`), and a DELETE stamps the marker
#   under the same lock (stamp_write_marker_locked, src/cache.rs:6103). A witnessed journal Add that folds after the stamp is
#   retired with no .meta and its .bin left in place (partition_superseded_fills, src/journal_consolidator.rs:9366). So after a DELETE an unlisted .bin is the product's only if it was renamed before the stamp.
# THE COMPARISON, AND EFS'S TIMESTAMP GRANULARITY. File time = max(ctime, mtime) of the .bin; marker time = mtime of the .wtok
#   (std::fs::write). Both are set by the one file server's clock. "Older" is strictly earlier. A rename after the stamp is
#   serialised after the marker's write by the slot lock, and a rename sets the renamed inode's ctime, so its file time is at or
#   after the marker time and it reads NOT older at any granularity; bytes written after the stamp set mtime at or after it too.
#   Equal times, which a coarse granule can give a rename just before the stamp, read NOT older and FAIL: granularity can cost a
#   false FAIL, never a pass, and the message prints each file's offset from its marker in ms.
# THE LIMIT. EFS does not move ctime on rename. A .bin whose bytes were written before the stamp and which was
#   renamed into place after it keeps both times before the stamp and reads OLDER, so this arm cannot see that case. The .meta arm
#   carries the verdict for it: a reader serves only ranges a .meta lists, and the product refuses such a publish under the slot lock
#   (fill_witness.holds, above). The PASS text for an older .bin says so.
dv_residue_line() {
    local r="" _ left cls="" meta=0 older=0 newer=0 nowtok=0 unopenable=0 sample="" cv
    cv="$(dv_cache_volume_why)"
    if [[ -n "$cv" ]]; then
        notrun "$1: ${cv}, so the cache residue of ${2} after DELETEs through the proxy cannot be read"
        return 0
    fi
    # A failed listing leaves the cache entries of ${2} unknown; report the error and the residue now on the shared cache.
    if [[ "$3" == LISTFAIL:* ]]; then
        left=$(dv_cache_residue "$2")
        apparatus "$1: the DIRECT version listing failed (${3#LISTFAIL:}), so no key was DELETEd through the proxy and the DELETE path is UNKNOWN; cache files left for ${2} (.meta, .bin older than the stamp, .bin not older, .bin with no .wtok, .bin that could not be opened | sample): ${left}"
        return 0
    fi
    # Zero (or unreadable) keys deleted means the fixture produced nothing, so a residue count says nothing about the DELETE path.
    if ! [[ "$3" =~ ^[0-9]+$ ]] || (( $3 == 0 )); then
        notrun "$1: the fixture produced no key to DELETE through the proxy (keys deleted='${3}'), so the cache residue of ${2} proves nothing about the DELETE path"
        return 0
    fi
    for _ in 1 2 3 4 5 6 7 8 9 10; do
        r=$(dv_cache_residue "$2")
        cls="${r%%|*}"
        [[ "$cls" =~ ^[0-9]+\ [0-9]+\ [0-9]+\ [0-9]+\ [0-9]+$ ]] || { r=UNREADABLE; break; }
        read -r meta older newer nowtok unopenable <<< "$cls"
        sample="${r#*|}"
        (( meta == 0 && newer == 0 && nowtok == 0 && unopenable == 0 )) && break
        sleep 2
    done
    if [[ "$r" == UNREADABLE ]]; then
        apparatus "$1: ${CACHE_DIR}/metadata/${BUCKET} is not readable from this client, or its residue could not be classified, so the cache residue of ${2} is UNKNOWN"
    elif (( meta > 0 || newer > 0 || nowtok > 0 )); then
        fail "$1: 20 s after DELETEs through the proxy for $3 key(s), ${2} still has ${meta} .meta (a serve path reads it), ${newer} .bin NOT older than its key's DELETE stamp .wtok (renamed at or after the stamp, or in the same timestamp granule) and ${nowtok} .bin with NO .wtok (the DELETE never stamped); ${older} .bin older than the stamp are the orphan rotation's, ${unopenable} .bin could not be opened: ${sample}"
    elif (( unopenable > 0 )); then
        apparatus "$1: UNOPENABLE: after DELETEs through the proxy for $3 key(s), no .meta remains for ${2}, but ${unopenable} range file(s) under it could not be opened from this client (not ENOENT), so their age against the DELETE stamp is UNKNOWN and so is the product verdict; ${older} older than the stamp: ${sample}"
    elif (( older > 0 )); then
        pass "$1: after DELETEs through the proxy for $3 key(s), no .meta remains for ${2}; ${older} unlisted range file(s) older than their key's DELETE stamp are left for the orphan rotation, which no reader serves. EFS does not move ctime on rename, so this arm cannot see a .bin written before the stamp and renamed after it; the .meta arm carries that case: ${sample}"
    else
        pass "$1: after DELETEs through the proxy for $3 key(s), no .meta or range file remains for ${2} (the 3.0.3 runs left 18)"
    fi
}
# <<< HELPERS DV
