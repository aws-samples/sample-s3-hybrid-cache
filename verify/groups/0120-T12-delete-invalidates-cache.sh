# DV_GROUP=T12 DV_ORDER=0120 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T12
DV_ORDER=0120
DV_LINES=2
# ── T12: DELETE invalidates cache ─────────────────────────────────────────────
echo ""
echo "T12: DELETE invalidates cache"
echo "  GROUP_START_EPOCH T12 $(date +%s)"
echo "delete-me-$(date +%s)" > "${WORKDIR}/t12.txt"
aws s3 cp "${WORKDIR}/t12.txt" "s3://${BUCKET}/$(dv_key t12.txt)" --endpoint-url "$ENDPOINT" --quiet
# Warm the cache
aws s3 cp "s3://${BUCKET}/$(dv_key t12.txt)" "${WORKDIR}/t12-warm.txt" --endpoint-url "$ENDPOINT" --quiet
# Delete via proxy
aws s3 rm "s3://${BUCKET}/$(dv_key t12.txt)" --endpoint-url "$ENDPOINT" --quiet
# Allow 6s for the RAM MetadataCache on other proxy instances to expire the stale
# entry. The proxy invalidates EFS files synchronously before responding to DELETE,
# but peer instances' MetadataCaches (refresh_interval default 5s) can serve a hit
# within that window if the GET lands on a different instance. 6s > 5s refresh_interval.
sleep 6
# GET after delete should return 404
T12_OUT=$(aws s3 cp "s3://${BUCKET}/$(dv_key t12.txt)" "${WORKDIR}/t12-after.txt" \
    --endpoint-url "$ENDPOINT" 2>&1 || true)
assert_contains "T12: GET after DELETE returns 404/NoSuchKey (cache invalidated)" "404\|NoSuchKey" "$T12_OUT"

# ── T12b: a DeleteObjects sent to //<bucket> invalidates the canonical entry ──
# PREDICATE. S3 reads a path-style request for //<bucket> as one for <bucket>: POST //<bucket>?delete deletes the keys it
#   names, and a HEAD or GET of /<bucket>/<key> then answers 404. The proxy invalidates the cached entries of the keys a
#   DeleteObjects names under the bucket's cache prefix, which it derives from the request path (bucket_cache_prefix in
#   src/bulk_write_invalidation.rs); when it derives none from //<bucket>, nothing is invalidated, and the canonical entry
#   is served after S3 deleted the object.
# FIXTURE. One key seeded direct to S3, then GETs of /<bucket>/<key> through the pinned proxy T12_PROXY (up to 10, 1 s apart)
#   until a response carries X-Cache: HIT, so the canonical entry is seen cached; POST //<bucket>?delete naming the key
#   through the same proxy; a HEAD direct to S3, which must answer 404 (S3 deleted it); 6 s, as for T12; then a GET of
#   /<bucket>/<key> through the pinned proxy. All four are signed by lib/sigreq.py, because the AWS CLI does not send a
#   doubled slash.
# FRESHNESS. A 404 is also what revalidation of an EXPIRED entry gives (a short get_ttl), so the entry's own stored expiry
#   (expires_at in its .meta, set from the rule-aware get_ttl) is read when the HIT is seen; the PASS needs it to lie after the
#   GET that follows the delete, so the entry was fresh and only the invalidation can explain the 404. Without a readable cache
#   volume the expiry is not read, and the line judges the 404 alone and says so. With a readable volume, an expiry that
#   cannot be read (no .meta found within 10 s, one that does not parse, or no numeric expires_at) reads APPARATUS.
# PASS: that GET answers 404 and the entry was fresh when it was sent. FAIL: it answers 200 (with X-Cache: HIT it was served
#   from an entry S3 no longer backs).
#   NOT-RUN: python3 cannot import boto3. APPARATUS: the entry was never seen cached, the DeleteObjects was not a 200
#   listing the key under Deleted, S3 still answers for the key, the GET's answer is neither 404 nor 200, or the entry's stored
#   expiry had passed by the time of the GET (or could not be read from a readable volume), so a 404 does not show the
#   invalidation.
# RED SIDE: a release that derives no cache prefix from //<bucket> answers the last GET 200 with X-Cache: HIT.
# WHAT WOULD MAKE IT PASS FOR THE WRONG REASON: an entry that was never cached (a 404 from S3 would then be the right answer
#   on any release), so the PASS needs the HIT before the delete; a DeleteObjects that deleted nothing, so the PASS needs
#   S3's own 404; an entry that expired before the GET, so the PASS needs its stored expiry after the GET.
T12_PROXY="${T12_PROXY:-${DV_P1}}"
T12B_KEY="$(dv_key t12b-doubled-slash.txt)"
T12B_VIA="$(dv_hostport "$T12_PROXY" "$DV_PROXY_PORT")"
T12B_WHY="$(dv_boto3_missing)"
if [[ -n "$T12B_WHY" ]]; then
    notrun "T12b: PRECONDITION MISSING, ${T12B_WHY}"
else
    # t12b_req METHOD VIA ENDPOINT PATH: one signed request; prints lib/sigreq.py's req line.
    t12b_req() {
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "${DV_ROOT}/lib/sigreq.py" req "$1" "$2" "$3" "$DV_S3_REGION" "$4" 2>/dev/null \
            || echo "ERR - - 0 - sigreq.py exited non-zero"
    }
    echo "doubled-slash-delete-$(date +%s)" > "${WORKDIR}/t12b.txt"
    T12B_PATH="/${BUCKET}/$(dv_scope "$T12B_KEY")"
    T12B_HIT=""; T12B_LOG=""
    if HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$T12B_KEY" --body "${WORKDIR}/t12b.txt" \
            --endpoint-url "$DV_DIRECT_EP" --region "$DV_S3_REGION" --no-cli-pager > /dev/null 2>&1; then
        for t12b_i in $(seq 1 10); do
            read -r t12b_st t12b_xc _ <<< "$(t12b_req GET "$T12B_VIA" "$ENDPOINT" "$T12B_PATH")"
            T12B_LOG+="${T12B_LOG:+, }#${t12b_i} ${t12b_st}/x-cache:${t12b_xc}"
            [[ "$t12b_st" == 200 && "$t12b_xc" == HIT ]] && { T12B_HIT="$t12b_i"; break; }
            sleep 1
        done
    else
        T12B_LOG="the direct seed PUT failed"
    fi
    # t12b_expiry: the cached entry's stored expires_at (epoch seconds) from its .meta, or the reason it cannot be read.
    t12b_expiry() {
        local m
        [[ -z "$(dv_cache_volume_why)" ]] || { echo "unread: $(dv_cache_volume_why)"; return 0; }
        m=$(find_cache_meta "t12b-doubled-slash.txt" | head -1)
        [[ -n "$m" && -f "$m" ]] || { echo "unread: no .meta for the key under ${CACHE_DIR}/metadata/${BUCKET}"; return 0; }
        python3 - "$m" <<'T12BPY' 2>/dev/null || echo "unread: the .meta did not parse"
import json, sys
m = json.load(open(sys.argv[1]))
e = m.get("expires_at")
print(e["secs_since_epoch"] if isinstance(e, dict) and "secs_since_epoch" in e else "unread: the .meta holds no expires_at")
T12BPY
    }
    if [[ -z "$T12B_HIT" ]]; then
        apparatus "T12b: APPARATUS, /${BUCKET}/${T12B_KEY} was never seen cached on ${T12_PROXY} (${T12B_LOG}), so a 404 after the DeleteObjects would prove nothing; the verdict is UNKNOWN"
    else
        t12b_exp="unread"
        for _ in $(seq 1 10); do t12b_exp=$(t12b_expiry); [[ "$t12b_exp" =~ ^[0-9]+$ || "$t12b_exp" == "unread: cache_volume"* ]] && break; sleep 1; done
        read -r t12b_dst t12b_listed t12b_dtgt t12b_dbody <<< "$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "${DV_ROOT}/lib/sigreq.py" \
            delete-objects "$T12B_VIA" "$ENDPOINT" "$DV_S3_REGION" "//${BUCKET}" "$(dv_scope "$T12B_KEY")" 2>/dev/null \
            || echo "ERR no - sigreq.py exited non-zero")"
        read -r t12b_hst _ <<< "$(t12b_req HEAD direct "$DV_DIRECT_EP" "$T12B_PATH")"
        sleep 6
        read -r t12b_gst t12b_gxc _ <<< "$(t12b_req GET "$T12B_VIA" "$ENDPOINT" "$T12B_PATH")"
        t12b_gat=$(date +%s)
        if [[ "$t12b_exp" =~ ^[0-9]+$ ]]; then t12b_fresh="entry's stored expiry $(( t12b_exp - t12b_gat )) s after the GET"; else t12b_fresh="entry's stored expiry ${t12b_exp}"; fi
        t12b_ctx="DeleteObjects sent as '${t12b_dtgt}' through ${T12_PROXY}: ${t12b_dst}, key listed under Deleted: ${t12b_listed}; direct HEAD after it: ${t12b_hst}; cached before it on GET #${T12B_HIT}; ${t12b_fresh}"
        if [[ "$t12b_dst" != 200 || "$t12b_listed" != yes ]]; then
            apparatus "T12b: APPARATUS, the DeleteObjects did not answer 200 listing the key under Deleted (${t12b_ctx}; body: ${t12b_dbody:-none}); the verdict is UNKNOWN"
        elif [[ "$t12b_hst" != 404 ]]; then
            apparatus "T12b: APPARATUS, S3 still answers ${t12b_hst} for the key after the DeleteObjects (${t12b_ctx}), so a 200 from the proxy would be right; the verdict is UNKNOWN"
        elif [[ "$t12b_gst" == 404 && "$t12b_exp" =~ ^[0-9]+$ ]] && (( t12b_exp <= t12b_gat )); then
            apparatus "T12b: APPARATUS, the GET after the DeleteObjects answered 404, but the entry's stored expiry had passed by then, so revalidation of an expired entry gives the same 404 (${t12b_ctx}); the verdict is UNKNOWN"
        elif [[ "$t12b_gst" == 404 && ! "$t12b_exp" =~ ^[0-9]+$ && -z "$(dv_cache_volume_why)" ]]; then
            apparatus "T12b: APPARATUS, the GET after the DeleteObjects answered 404, but the entry's stored expiry was not read from the readable cache volume (${t12b_exp#unread: }), so whether revalidation answered it is unknown (${t12b_ctx}); the verdict is UNKNOWN"
        elif [[ "$t12b_gst" == 404 ]]; then
            pass "T12b: after POST //${BUCKET}?delete through ${T12_PROXY}, a GET of /${BUCKET}/${T12B_KEY} through it answers 404, as S3 does; $([[ "$t12b_exp" =~ ^[0-9]+$ ]] && echo "the entry was still fresh by its stored expiry, so the 404 is the invalidation's" || echo "the stored expiry was not read, so the 404 is judged alone") (${t12b_ctx})"
        elif [[ "$t12b_gst" == 200 ]]; then
            fail "T12b: after POST //${BUCKET}?delete through ${T12_PROXY}, a GET of /${BUCKET}/${T12B_KEY} through it answers 200 (X-Cache: ${t12b_gxc}) while S3 answers 404: the DeleteObjects did not invalidate the canonical entry, which is served from the cache (${t12b_ctx})"
        else
            apparatus "T12b: APPARATUS, the GET after the DeleteObjects answered '${t12b_gst}' (X-Cache: ${t12b_gxc}), neither 404 nor 200 (${t12b_ctx}); the verdict is UNKNOWN"
        fi
    fi
fi

