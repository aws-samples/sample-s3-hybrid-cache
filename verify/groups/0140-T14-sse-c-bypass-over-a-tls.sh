# DV_GROUP=T14 DV_ORDER=0140 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T14
DV_ORDER=0140
DV_LINES=3
# ── T14: SSE-C bypass over a TLS upstream ─────────────────────────────────────
# WHY NOT $BUCKET. The fleet config carries T22's
# `"s3.<region>.amazonaws.com:80": { scheme: http }` override, and
# HttpProxy::handle_put_request's SSE-C early return forwards through
# forward_signed_request_streaming -> resolve_signed_upstream_transport(host, 80),
# whose override arm returns `tls: None` for a Plaintext match. So the proxy->S3
# hop for $BUCKET is CLEARTEXT, and S3 refuses every SSE-C request on it:
#   InvalidArgument ... Requests specifying Server Side Encryption with Customer
#   provided keys must be made over a secure connection.
# That is the text S3 returns on a cleartext hop. It reproduces byte-for-byte
# with a direct cleartext PUT to S3 from outside the fleet, which is
# the evidence the override, not the proxy, produced it. T14a therefore reads the
# refusal text and does not accept ANY failure as a pass: a proxy 5xx on an SSE-C PUT
# must not pass it.
#
# HOST CHOICE. s3.us-east-1.amazonaws.com, bucket the buckets.sse_c bucket:
#   - no documented override (the fleet's list is the <region>:80 DNS key plus
#     three origin IP literals), so it takes the secure-default behaviour arm:
#     distributed IP + verified TLS on 443;
#   - no other group touches us-east-1 (grep the script for the region before
#     reusing it anywhere else);
#   - NOT eu-west-2 / eu-central-1, which T39 needs cold;
#   - pinned to P2, not T39's P1, so this group does not even
#     register an extra endpoint on the proxy whose endpoint count T39b reads;
#   - the bucket is unversioned, so the in-group cleanup leaves no noncurrent
#     versions behind.
# A successful SSE-C PUT is itself proof the hop was TLS: S3 checks the secure
# connection before anything else (on an SSE-C-blocking bucket
# a cleartext PUT gets the secure-connection error, a TLS PUT gets the bucket block
# below).
#
# SECOND PRECONDITION: A BUCKET THAT ACCEPTS SSE-C. A bucket whose default encryption lists SSE-C in
# BlockedEncryptionTypes (S3's default for a new bucket) refuses the PUT over TLS with:
#   AccessDenied ... because this bucket has blocked upload requests that specify
#   Server Side Encryption with Customer provided keys (SSE-C).
# That is a bucket ENCRYPTION setting, not a bucket policy. So buckets.sse_c names a bucket kept for this group
# only, in a region the fleet has no upstream override for, with default encryption SSE-S3 (AES256),
# BlockedEncryptionTypes [NONE] (SSE-C accepted), all four public-access blocks on and no bucket policy. A lifecycle rule
# that expires every object and aborts incomplete multipart uploads after one day makes anything a killed run leaves
# behind disappear without cleanup. The test client's credentials need s3:* on it. Do not put other groups' fixtures here.
#
# RED SIDE OF THE PRECONDITION: T14_BUCKET=an SSE-C-blocking bucket, which still
# blocks SSE-C. T14a then fails naming PRECONDITION MISSING ... BlockedEncryptionTypes
# and T14b/T14c report NOT EVALUATED, still 3 lines. The same text on the default
# bucket means its encryption configuration has been changed.
#
# NAME THE BRANCH (T14c). Two src/ decisions keep an SSE-C response out of the
# cache, both `if Self::has_sse_c_headers(..)` early returns placed ahead of
# generate_cache_key / resolve_settings: HttpProxy::handle_put_request (no
# write-through, forward verbatim, invalidate on success) and
# HttpProxy::handle_get_head_request (no lookup, no store). The keyless GET
# carries NO SSE-C header, so it does NOT take the bypass: it takes the ordinary
# lookup, which can only serve bytes if an entry for the key exists. So T14c
# asserts the entry does not exist (no .meta, no .bin on shared storage) — the
# thing the keyless lookup reads — and separately that the keyless response did
# not carry the plaintext. "The keyless GET was refused" alone would prove nothing:
# S3 refuses it on a cache miss whatever the proxy did.
#
# THE ABSENCE MUST NOT BE VACUOUS. A bucket that has never been cached has no
# metadata/<bucket>/ directory at all, and `find` on it returns nothing either way.
# So a plain control object is PUT through the same proxy to the same bucket AFTER
# the SSE-C requests, and T14c waits (positive condition, up to 20s) for ITS .meta
# to appear before reading the SSE-C absence. That proves the lookup path works
# for this bucket and that the write-through mechanism has had at least as long
# for the SSE-C key as for the control.
#
# RED SIDE OF THE CACHE PROPERTY (T14c): not constructible on the fleet without a product change (a binary with
# either has_sse_c_headers early return removed). No test under tests/ covers the
# exclusion; src/http_proxy.rs's inline test_has_sse_c_headers_* tests cover the
# header-detection predicate only, not that the cache stays empty.
#
# LINES: exactly 3 (T14a, T14b, T14c) in every state.
# CLEANUP: in-group, through the pinned proxy (the EXIT trap only covers $BUCKET).
# A run killed mid-group leaves two tiny RUN_ID-prefixed objects in T14_BUCKET,
# which the default bucket's lifecycle rule expires within a day.
echo ""
echo "T14: SSE-C bypass over a TLS upstream (proxy must forward, never cache)"
echo "  GROUP_START_EPOCH T14 $(date +%s)"
T14_PROXY="${T14_PROXY:-${DV_P2}}"
# Default accepts SSE-C; T14_BUCKET=an SSE-C-blocking bucket (SSE-C blocked) is
# the precondition's red side. See SECOND PRECONDITION above.
T14_BUCKET="${T14_BUCKET:-${DV_SSEC_BUCKET}}"
T14_REGION="${T14_REGION:-${DV_SSEC_REGION}}"
if [[ -z "$T14_BUCKET" ]]; then
T14_NOB="PRECONDITION MISSING: buckets.sse_c is not set in ${DV_CONFIG_PATH}; name a bucket that accepts SSE-C, as bucket@region (see this group's banner)"
notrun "T14a: ${T14_NOB}"
notrun "T14b: ${T14_NOB}"
notrun "T14c: ${T14_NOB}"
else
T14_SSEC_KEY="$(dv_key t14-ssec.txt)"
T14_CTRL_KEY="$(dv_key t14-control.txt)"
# Pinned via forward-proxy routing, as T39 does: the signed Host stays
# s3.<region>.amazonaws.com (the override-match key), and client-side DNS for this
# region is irrelevant because the client dials the proxy IP.
t14_aws() {
    HTTP_PROXY="$(dv_px "${T14_PROXY}")" NO_PROXY="169.254.169.254" \
        aws --endpoint-url "$(dv_proxy_ep "${T14_REGION}")" --region "$T14_REGION" "$@"
}
# t14_find TREE EXT FRAGMENT — find_cache_meta/find_cache_bins for T14_BUCKET.
t14_find() {
    local tree="$1" ext="$2" enc
    enc=$(scoped_key_pattern "$3")
    find "$CACHE_DIR/$tree/$T14_BUCKET" -maxdepth 4 -name "*.${ext}" 2>/dev/null \
        | grep "$enc" || true
}
# 32-byte key, base64, plus the MD5 of the raw bytes. Supplying the MD5 makes
# botocore send the key header verbatim (with --debug: 44-char
# header decoding to 32 bytes, MD5 header equal to T14_KEY_MD5).
T14_KEY_RAW=$(openssl rand -base64 32)
T14_KEY_MD5=$(echo "$T14_KEY_RAW" | base64 -d | openssl dgst -md5 -binary | base64)
echo "ssec-test-$(date +%s)-${RUN_ID}" > "${WORKDIR}/t14.txt"
echo "t14-control-$(date +%s)-${RUN_ID}" > "${WORKDIR}/t14-control.txt"
echo "  T14 target: s3://${T14_BUCKET}/${T14_SSEC_KEY} via proxy ${T14_PROXY} (upstream expected TLS/443, no override)"

if T14_PUT=$(t14_aws s3api put-object \
        --bucket "$T14_BUCKET" --key "$T14_SSEC_KEY" \
        --body "${WORKDIR}/t14.txt" \
        --sse-customer-algorithm AES256 \
        --sse-customer-key "$T14_KEY_RAW" \
        --sse-customer-key-md5 "$T14_KEY_MD5" --output json 2>&1); then
    T14_PUT_OK=true
else
    T14_PUT_OK=false
fi
T14_PUT_TEXT=$(echo "$T14_PUT" | tr '\n' ' ' | cut -c1-400)

if [[ "$T14_PUT_OK" != "true" ]]; then
    if echo "$T14_PUT" | grep -q "must be made over a secure connection"; then
        T14_CAUSE="CLEARTEXT UPSTREAM HOP — S3 saw SSE-C over plain HTTP, so s3.${T14_REGION}.amazonaws.com:80 matches an upstream_overrides entry with scheme http on proxy ${T14_PROXY}; check the deployed config.yaml, or move T14_BUCKET to a region with no override"
        T14_EMIT=fail  # a config fault on the fleet: the run must red
    elif echo "$T14_PUT" | grep -q "blocked upload requests that specify Server Side Encryption with Customer provided keys"; then
        T14_CAUSE="PRECONDITION MISSING — ${T14_BUCKET} lists SSE-C in its default-encryption BlockedEncryptionTypes (a bucket encryption setting, not a policy). The upstream hop WAS TLS, since S3 checks that first. Expected if T14_BUCKET was overridden to the SSE-C-blocked red-side bucket; on the default ${DV_SSEC_BUCKET} it means that bucket's encryption configuration changed since the group last passed (check get-bucket-encryption)"
        T14_EMIT=notrun  # a bucket setting outside the proxy: the group did not run
    else
        T14_CAUSE="UNRECOGNISED REJECTION — neither the cleartext-hop nor the bucket-block text; read it as a possible proxy fault until shown otherwise"
        T14_EMIT=fail  # possible proxy fault until shown otherwise
    fi
    "$T14_EMIT" "T14a: SSE-C PUT through the proxy did not succeed. CAUSE: ${T14_CAUSE}. Rejection: ${T14_PUT_TEXT}"
    notrun "T14b: NOT EVALUATED — no SSE-C object exists (T14a), so a keyed read-back cannot be checked. SSE-C bypass is UNVERIFIED on this run"
    notrun "T14c: NOT EVALUATED — no SSE-C object exists (T14a), so neither the keyless refusal nor the absence of a cache entry can be checked. SSE-C bypass — plaintext of an SSE-C object never cached and served keyless — is UNVERIFIED on this run"
else
    # T14a: the PUT succeeded AND S3 reports it applied SSE-C, so the object really
    # is SSE-C and the hop really was TLS.
    if echo "$T14_PUT" | grep -q '"SSECustomerAlgorithm": *"AES256"'; then
        pass "T14a: SSE-C PUT through the proxy succeeded over a TLS upstream (S3 reports SSECustomerAlgorithm=AES256)"
    else
        fail "T14a: SSE-C PUT exited 0 but S3's response does not report SSECustomerAlgorithm=AES256, so the stored object may not be SSE-C. Response: ${T14_PUT_TEXT}"
    fi

    # T14b: a GET WITH the key returns the exact bytes (and S3 confirms SSE-C).
    if T14_GET=$(t14_aws s3api get-object \
            --bucket "$T14_BUCKET" --key "$T14_SSEC_KEY" \
            --sse-customer-algorithm AES256 \
            --sse-customer-key "$T14_KEY_RAW" \
            --sse-customer-key-md5 "$T14_KEY_MD5" \
            --output json "${WORKDIR}/t14-get.txt" 2>&1) \
        && diff -q "${WORKDIR}/t14.txt" "${WORKDIR}/t14-get.txt" >/dev/null 2>&1 \
        && echo "$T14_GET" | grep -q '"SSECustomerAlgorithm": *"AES256"'; then
        pass "T14b: SSE-C GET with the correct key returns the exact bytes"
    else
        fail "T14b: SSE-C GET with the correct key did not return the exact bytes with SSECustomerAlgorithm=AES256. Output: $(echo "$T14_GET" | tr '\n' ' ' | cut -c1-300)"
    fi

    # Keyless GET. Expected: S3's 400 InvalidRequest, forwarded on a cache miss.
    rm -f "${WORKDIR}/t14-nokey.txt"
    if T14_NOKEY=$(t14_aws s3api get-object \
            --bucket "$T14_BUCKET" --key "$T14_SSEC_KEY" \
            "${WORKDIR}/t14-nokey.txt" 2>&1); then
        T14_NOKEY_OK=true
    else
        T14_NOKEY_OK=false
    fi
    T14_NOKEY_TEXT=$(echo "$T14_NOKEY" | tr '\n' ' ' | cut -c1-300)
    if diff -q "${WORKDIR}/t14.txt" "${WORKDIR}/t14-nokey.txt" >/dev/null 2>&1; then
        T14_NOKEY_PLAINTEXT=true
    else
        T14_NOKEY_PLAINTEXT=false
    fi

    # Control: a plain PUT through the same proxy to the same bucket, then wait for
    # its .meta. This is what makes the SSE-C absence below evidence.
    # PINNED — t14_aws sends through ${T14_PROXY}, so read that proxy only.
    T14_WT_BEFORE=$(wt_setup_abandoned "$T14_PROXY")
    t14_aws s3api put-object --bucket "$T14_BUCKET" --key "$T14_CTRL_KEY" \
        --body "${WORKDIR}/t14-control.txt" >/dev/null 2>&1 || true
    T14_WT_AFTER=$(wt_setup_abandoned "$T14_PROXY")
    T14_CTRL_META=""
    if [[ -d "$CACHE_DIR/metadata" ]]; then
        for _ in $(seq 1 20); do
            T14_CTRL_META=$(dv_meta_seen "t14-control.txt" "$T14_BUCKET")
            [[ -n "$T14_CTRL_META" ]] && break
            sleep 1
        done
    fi
    T14_SSEC_META=$(t14_find metadata meta "t14-ssec.txt")
    T14_SSEC_BINS=$(t14_find ranges bin "t14-ssec.txt")

    # T14c: the keyless GET is refused with S3's 400 AND carries no plaintext AND no
    # cache entry for the SSE-C key exists, with the control proving the lookup works.
    if [[ "$T14_NOKEY_OK" == "true" || "$T14_NOKEY_PLAINTEXT" == "true" ]]; then
        fail "T14c: SECURITY — a keyless GET of an SSE-C object SUCCEEDED or returned the plaintext (exit_ok=${T14_NOKEY_OK} plaintext=${T14_NOKEY_PLAINTEXT}). meta='${T14_SSEC_META}' bins='$(echo "$T14_SSEC_BINS" | head -1)'. Output: ${T14_NOKEY_TEXT}"
    elif [[ -n "$(dv_cache_volume_why)" ]]; then
        notrun "T14c: $(dv_cache_volume_why), so the absence of a cache entry for the SSE-C key cannot be checked (the keyless GET returned no plaintext). Keyless output: ${T14_NOKEY_TEXT}"
    elif [[ -n "$T14_SSEC_META" || -n "$T14_SSEC_BINS" ]]; then
        fail "T14c: SECURITY — a cache entry exists for the SSE-C key (meta='${T14_SSEC_META}' bins='$(echo "$T14_SSEC_BINS" | head -1)'), so the has_sse_c_headers bypass in handle_put_request or handle_get_head_request did not hold; a keyless GET is one lookup away from the plaintext"
    elif [[ ! -d "$CACHE_DIR/metadata" ]]; then
        apparatus "T14c: APPARATUS — ${CACHE_DIR}/metadata is not a directory on the test client, so the absence of a cache entry cannot be checked. Product verdict UNKNOWN. Keyless output: ${T14_NOKEY_TEXT}"
    elif [[ -z "$T14_CTRL_META" ]]; then
        apparatus "T14c: APPARATUS — the control object's .meta never appeared under ${CACHE_DIR}/metadata/${T14_BUCKET} within 20s, so an absent SSE-C entry is not evidence (the lookup may be looking in the wrong place). Product verdict UNKNOWN. Keyless output: ${T14_NOKEY_TEXT}"
    elif ! echo "$T14_NOKEY" | grep -q "InvalidRequest\|(400)\|Bad Request"; then
        fail "T14c: keyless GET was refused, but not with S3's 400 InvalidRequest — no cache entry exists, so this is not a leak, but the refusal is unexplained: ${T14_NOKEY_TEXT}"
    else
        pass "T14c: keyless GET of the SSE-C object refused by S3 (400) with no plaintext, and no .meta/.bin exists for it while the control's .meta does ($(basename "$T14_CTRL_META"))"
    fi
fi

# In-group cleanup through the pinned proxy (also invalidates the control's entry).
t14_aws s3 rm "s3://${T14_BUCKET}/$(dv_key "")" --recursive --quiet >/dev/null 2>&1 || true
rm -f "${WORKDIR}/t14.txt" "${WORKDIR}/t14-get.txt" "${WORKDIR}/t14-nokey.txt" "${WORKDIR}/t14-control.txt"
fi
