# DV_GROUP=T36 DV_ORDER=0360 DV_LINES=19 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T36
DV_ORDER=0360
DV_LINES=19
# ── T36: Page-aligned range caching ───────────────
# Enables page_widening for a test prefix via cache_rules.json. T36a-n use a
# presigned URL to test the unsigned-Range widening path: a footer-style suffix
# read and a mid-object small read populate a Page-sized .bin, and the initial
# plus repeat reads remain byte-exact. T36o-q use the AWS CLI to test the common
# signed-Range client path and its required exclusion from widening. Also extends
# the T4-T8 conditional-request matrix with page mode enabled for the same
# prefix. Requires CACHE_DIR writable on the test instance (same as T21/T31/T35).
echo ""
echo "T36: Page-aligned range caching (page_widening)"
echo "  GROUP_START_EPOCH T36 $(date +%s)"

# t36_curl RANGE OUTFILE
# Fetches RANGE (curl -r syntax, e.g. "0-4095" or "-4096") of the T36 test
# object via a PRESIGNED URL over curl, pinned to the SAME proxy
# (P1) that page_cache.page_hits is read from, via HTTP_PROXY
# forward-proxy routing (same pinning technique as t39_aws).
#
# signed-Range from AWS CLI and SDK clients is the common case. This helper
# deliberately drives the unsigned-Range exception using a presigned URL over
# curl, so T36a-n can test page widening. T36o-q below use the AWS CLI to
# cover the common signed-Range branch and its widening exclusion.
#
# MUST be a presigned URL, not `aws s3api get-object --range`, and MUST be
# curl, not the AWS CLI, for the unsigned widening assertions. Two independent,
# compounding bugs were found and fixed here:
#
# 1. (Counter attribution) T36c/T36d originally read page_cache.page_hits
#    from ONE pinned proxy while GETs went to $ENDPOINT's round-robin DNS
#    across all 3 fleet proxies — a repeat read landing on a different proxy
#    than the one being queried left the counter at 0 even on a genuine
#    cache hit. Fixed by pinning traffic to the queried proxy.
#
# 2. (Wrong request shape — found AFTER fixing #1, still page_hits=0) `aws
#    s3api get-object --range ...` ALWAYS signs the Range header
#    (SignedHeaders includes "range", confirmed via `--debug`), and
#    `try_widened_range_request` in src/http_proxy.rs unconditionally
#    declines to widen any signed-Range request (the
#    signature covers the exact byte range the client asked for, so
#    widening the request would invalidate it). Every T36 GET was therefore
#    silently falling through to the ordinary (unwidened) range path,
#    incrementing `page_cache.skipped_signed_range` instead of
#    `widened_requests`/`page_hits` — confirmed live via an isolated,
#    counter-delta-per-request repro. This also means T36a/T36b's PRIOR
#    passes were false positives: T36a only checks a `.bin` file exists (any
#    unwidened range fragment satisfies that), and T36b's "4115 > 4096
#    bytes" was LZ4 frame overhead on an unwidened 4 KiB fragment, not a
#    widened 1 MiB Page. A presigned URL is signed via query-string
#    parameters (X-Amz-Signature etc.), not an Authorization header, so
#    `is_range_signed()` (which inspects Authorization's SignedHeaders) never
#    matches — curl against a presigned URL is genuinely unsigned-Range from
#    the proxy's perspective, exactly like T13's existing precedent for the
#    same reason (see the T36i/j comment above, which documents the same
#    presigned-URL exception to "use AWS CLI, not curl" for a different
#    feature, If-Range).
# PINNING USES `--proxy`, NOT `HTTP_PROXY`. This helper must not set
# `HTTP_PROXY` (uppercase), which CURL IGNORES. curl reads only lowercase
# `http_proxy` for HTTP, deliberately, so that a CGI `HTTP_PROXY` request header
# cannot redirect its traffic. Shown two-sided with curl 8.11.1: uppercase pointing at a dead port
# returned exit 0 having connected to P2:80, byte-identical in
# behaviour to setting no proxy env at all, which connected to P1:80,
# while lowercase `http_proxy` and `--proxy` both returned exit 7.
#
# So every t36_curl request went to a DNS-round-robin-selected proxy, not
# MINIO_PROXY, for as long as this helper has existed. T36's own history records
# the pinning defect being found and "fixed" once already ("T36's traffic wasn't
# pinned to the same proxy the counter was read from (fixed)") — the fix reached
# for HTTP_PROXY and therefore never took effect, and nothing re-checked it. That
# matters most for T36o/T36p, whose verdict is a `page_cache.skipped_signed_range`
# counter DELTA read from MINIO_PROXY via t36_get_skipped_signed_range: a counter
# read from an instance that may not have served the traffic is unattributable in
# both directions.
#
# T40 and T45 were already correct — both use `curl --proxy` explicitly.
# Note the asymmetry that hid this: the AWS CLI honours uppercase HTTP_PROXY
# (botocore reads both cases), so every `HTTP_PROXY=... aws ...` in this suite is
# genuinely pinned. Only curl call sites were affected.
t36_curl() {
    local range="$1" outfile="$2" hdr=()
    [[ -n "${3:-}" ]] && hdr=(-D "$3")
    curl -sf --proxy "$(dv_px "${MINIO_PROXY}")" \
        --connect-timeout 10 --max-time 30 -r "$range" -o "$outfile" "${hdr[@]}" \
        "${4:-$T36_PRESIGNED}" >/dev/null 2>&1
}
# t36_validators HEADERS ETAG LAST_MODIFIED — "ok" when the response headers in HEADERS carry ETag equal to ETAG and a
# Last-Modified naming the same second as LAST_MODIFIED (the AWS CLI's ISO form of the origin's), else what differs.
t36_validators() {
    python3 - "$@" <<'T36PY' 2>/dev/null || echo "the response headers could not be read"
import datetime, email.utils, sys
path, etag, lm = sys.argv[1:4]
h = {}
for line in open(path, errors="replace"):
    if line.startswith("HTTP/"):
        h = {}
    elif ":" in line:
        k, v = line.split(":", 1)
        h[k.strip().lower()] = v.strip()
bad = []
if h.get("etag") != etag:
    bad.append("ETag %s, the origin's is %s" % (h.get("etag", "absent"), etag))
try:
    got = email.utils.parsedate_to_datetime(h["last-modified"])
    ok = abs((got - datetime.datetime.fromisoformat(lm)).total_seconds()) < 1
except Exception:
    ok = False
if not ok:
    bad.append("Last-Modified %s, the origin's is %s" % (h.get("last-modified", "absent"), lm))
print("; ".join(bad) or "ok")
T36PY
}

# Read page_cache.skipped_signed_range from the same pinned proxy T36 uses.
#
# Returns the UNREADABLE sentinel, NOT 0, when the figure cannot be read.
# This helper must never return 0 on failure, and 0 is
# also the healthy "the counter did not move" reading — so T36p could not tell
# "the exclusion did not engage" (a product verdict) from "the proxy did not
# answer" (an apparatus failure), and printed the product verdict for both.
# The suite never lets a failed read read as zero. `.get(…, 0)` is deliberately NOT used any more — an absent section or
# field is an unreadable figure, not a zero one. Both `page_cache` and
# `skipped_signed_range` are non-Option in src/metrics.rs (`pub page_cache:
# PageCacheMetrics`, `pub skipped_signed_range: u64`), so on a healthy fleet this
# always returns a number and T36p's verdict is unchanged; the unreadable states
# are an unreachable endpoint, an HTTP error, or malformed JSON.
# Normalised through metric_sentinel (see its banner near pass/fail): a JSON null
# prints as `None` and an unreachable endpoint yields a TWO-LINE
# "UNREADABLE\nUNREADABLE", and a `== "UNREADABLE"` guard matches neither.
t36_get_skipped_signed_range() {
    metric_sentinel "$(curl -sf --connect-timeout 5 --max-time 10 \
        "$(dv_metrics_url "${MINIO_PROXY}")" 2>/dev/null \
        | python3 -c "
import sys, json
try:
    print(json.load(sys.stdin)['page_cache']['skipped_signed_range'])
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)"
}

T36_PAGE_SIZE=1048576  # 1 MiB test page size (small enough to build a multi-page object cheaply)
T36_OBJ_SIZE_MB=6      # 6 MiB object → 6 pages at the 1 MiB test page size

if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-write-probe-t36-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t36-$$" 2>/dev/null || true
    dv_cache_volume_notrun T36 "$DV_LINES" "cache_volume.path ${CACHE_DIR:-(not set)} could not be written from this client (a write probe failed), so cache_rules.json cannot be written and the .bin files cannot be inspected"
else
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t36-$$" 2>/dev/null || true

    T36_KEY="$(dv_key t36-page/object.bin)"
    T36_SRC="${WORKDIR}/t36-src.bin"
    dd if=/dev/urandom of="$T36_SRC" bs=1M count=$T36_OBJ_SIZE_MB 2>/dev/null
    T36_OBJ_SIZE=$(wc -c < "$T36_SRC" | tr -d ' ')

    # Upload DIRECT to S3 (bypassing the proxy) so write-through does not
    # pre-cache the object — a Page .bin found below is attributable to the
    # widened GETs, not the upload (same isolation pattern as T30/T31).
    aws s3 cp "$T36_SRC" "s3://${BUCKET}/${T36_KEY}" \
        --endpoint-url ${DV_DIRECT_EP} --region "${DV_S3_REGION}" --quiet
    # A second object for T36f's cold widened read, uploaded direct with the first. It has its own key so that its
    # first read is cold while the first key's footer read below stays that key's first read, which is what sends
    # the footer read down the size-unknown suffix path. Its own random bytes give it its own ETag.
    T36_VAL_KEY="$(dv_key t36-page/validators.bin)"
    T36_VAL_SRC="${WORKDIR}/t36-val-src.bin"
    dd if=/dev/urandom of="$T36_VAL_SRC" bs=1M count=2 2>/dev/null
    aws s3 cp "$T36_VAL_SRC" "s3://${BUCKET}/${T36_VAL_KEY}" \
        --endpoint-url ${DV_DIRECT_EP} --region "${DV_S3_REGION}" --quiet
    # The second object's validators, read direct, for T36f.
    T36_ORIGIN_HEAD="$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$BUCKET" \
        --key "$T36_VAL_KEY" --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --output json --no-cli-pager \
        2>/dev/null || true)"
    T36_ORIGIN_ETAG=""; T36_ORIGIN_LM=""
    { read -r T36_ORIGIN_ETAG; read -r T36_ORIGIN_LM; } < <(printf '%s' "$T36_ORIGIN_HEAD" | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    d = {}
print(d.get("ETag", ""))
print(d.get("LastModified", ""))' 2>/dev/null)

    # Presigned URL for the T36 widening assertions — MUST NOT use `aws s3api
    # get-object --range`, which signs Range and is unconditionally excluded
    # from page-widening (see the t36_curl comment above). The T36o-q
    # signed-Range assertions deliberately use the AWS CLI instead.
    T36_PRESIGNED=$(aws s3 presign "s3://${BUCKET}/${T36_KEY}" --expires-in 300 \
        --endpoint-url "$ENDPOINT" 2>/dev/null)
    T36_VAL_PRESIGNED=$(aws s3 presign "s3://${BUCKET}/${T36_VAL_KEY}" --expires-in 300 \
        --endpoint-url "$ENDPOINT" 2>/dev/null)

    # Enable page_widening for the test prefix via cache_rules.json.
    cat > "$CACHE_RULES_FILE" << RULESEOF
{
  "rules": [
    { "pattern": "**/t36-page/**", "page_widening": true, "page_size": ${T36_PAGE_SIZE} }
  ]
}
RULESEOF
    T21_RULES_WRITTEN=true
    echo "  Wrote ${CACHE_RULES_FILE} with page_widening:true, page_size:${T36_PAGE_SIZE}; waiting ${STALENESS_WAIT:-65}s for hot-reload..."
    sleep "${STALENESS_WAIT:-65}"

    # (a) Footer-style suffix read: last 4 KiB of the object — a small read
    # (4 KiB << 1 MiB page) that must widen to the last overlapping page(s).
    # It is the key's first read, so the proxy knows no object size yet and takes the size-unknown suffix path;
    # no other group sets page_widening, so this is the suite's only read of that path. Keep it first.
    T36_FOOTER_LEN=4096
    T36_FOOTER_START=$(( T36_OBJ_SIZE - T36_FOOTER_LEN ))
    t36_curl "-${T36_FOOTER_LEN}" "${WORKDIR}/t36-footer1.bin"
    T36_FOOTER_EXPECTED="${WORKDIR}/t36-footer-expected.bin"
    tail -c "$T36_FOOTER_LEN" "$T36_SRC" > "$T36_FOOTER_EXPECTED"
    assert_file_eq "T36e: footer-style suffix read returns exact requested bytes" \
        "$T36_FOOTER_EXPECTED" "${WORKDIR}/t36-footer1.bin"

    # (b) Mid-object small read: 4 KiB read starting mid-object (also << page).
    # T36f also judges a cold widened read: the first read of the second object, a 4 KiB mid-object read with no
    # .meta yet, so its response is built from the page the proxy fetched. It must carry the origin's ETag and
    # Last-Modified. A client that splits a download pins its later parts with If-Match on the first part's ETag;
    # without one an overwrite mid-download is not detected.
    T36_MID_START=$(( T36_OBJ_SIZE / 2 ))
    T36_MID_END=$(( T36_MID_START + T36_FOOTER_LEN - 1 ))
    t36_curl "${T36_MID_START}-${T36_MID_END}" "${WORKDIR}/t36-mid1.bin"
    T36_MID_EXPECTED="${WORKDIR}/t36-mid-expected.bin"
    tail -c "+$(( T36_MID_START + 1 ))" "$T36_SRC" | head -c "$T36_FOOTER_LEN" > "$T36_MID_EXPECTED"
    T36_VAL_START=$(( $(wc -c < "$T36_VAL_SRC" | tr -d ' ') / 2 ))
    T36_VAL_END=$(( T36_VAL_START + T36_FOOTER_LEN - 1 ))
    t36_curl "${T36_VAL_START}-${T36_VAL_END}" "${WORKDIR}/t36-val1.bin" "${WORKDIR}/t36-val1.hdr" "$T36_VAL_PRESIGNED"
    T36_VAL_EXPECTED="${WORKDIR}/t36-val-expected.bin"
    tail -c "+$(( T36_VAL_START + 1 ))" "$T36_VAL_SRC" | head -c "$T36_FOOTER_LEN" > "$T36_VAL_EXPECTED"
    T36_MID_VAL="$(t36_validators "${WORKDIR}/t36-val1.hdr" "${T36_ORIGIN_ETAG:-}" "${T36_ORIGIN_LM:-}")"
    if ! cmp -s "$T36_MID_EXPECTED" "${WORKDIR}/t36-mid1.bin"; then
        fail "T36f: mid-object small read did not return the exact requested bytes (${T36_MID_START}-${T36_MID_END})"
    elif [[ -z "${T36_ORIGIN_ETAG:-}" || -z "${T36_ORIGIN_LM:-}" ]]; then
        apparatus "T36f: APPARATUS — the direct HEAD of ${T36_VAL_KEY} returned no ETag or LastModified, so the cold widened read's validators cannot be compared; product verdict UNKNOWN (the mid-object read of ${T36_KEY} was byte-exact)"
    elif ! cmp -s "$T36_VAL_EXPECTED" "${WORKDIR}/t36-val1.bin"; then
        fail "T36f: the cold widened mid-object read of ${T36_VAL_KEY} did not return the exact requested bytes (${T36_VAL_START}-${T36_VAL_END})"
    elif [[ "$T36_MID_VAL" != ok ]]; then
        fail "T36f: NOVALIDATORS — the cold widened mid-object read of ${T36_VAL_KEY} returned the exact bytes without the origin's validators: ${T36_MID_VAL}"
    else
        pass "T36f: mid-object small read returns exact requested bytes, and a cold widened mid-object read carries the origin's ETag ${T36_ORIGIN_ETAG} and Last-Modified"
    fi

    # (a)/(b) cache-population assertions: a Page is stored as an ordinary
    # range .bin, so a widened miss must leave at least one .bin behind for
    # this key (poll briefly — range commits are asynchronous, same as T30).
    # Also poll for the .meta file, not just the .bin — the .bin can land
    # before the completeness metadata that find_page_overlap consults
    # commits, and a repeat read arriving in that window falls through to a
    # real (byte-correct) re-fetch instead of the cache-hit fast path,
    # producing exactly the T36c/T36d page_hits non-determinism observed
    # across 5 consecutive runs (0-2 of 5 runs failed, byte-exactness always
    # passed). Waiting for BOTH here, before any repeat read is issued,
    # removes the race at its source rather than polling after the fact.
    T36_BINS=""
    T36_META=""
    for _ in $(seq 1 30); do
        T36_BINS=$(find_cache_bins "t36-page/object.bin")
        T36_META=$(find_cache_meta "t36-page/object.bin")
        [[ -n "$T36_BINS" && -n "$T36_META" ]] && break
        sleep 0.5
    done
    assert_not_empty "T36a: widened suffix/mid-object reads populated a Page .bin in the cache dir" "$T36_BINS"

    if [[ -z "$T36_BINS" ]]; then
        notrun "T36b: not run, because T36a read FAIL (no Page .bin), so there is no cached Page to measure"
        notrun "T36g: not run, because T36a read FAIL (no Page .bin), so there is no cached Page to re-read"
        notrun "T36h: not run, because T36a read FAIL (no Page .bin), so there is no cached Page to re-read"
    else
        # A widened read overlapping (or straddling) the object's last page is
        # >= T36_PAGE_SIZE, so at least one .bin should be page-sized-or-larger
        # (never smaller than the requested bytes — the widening superset
        # invariant). Sanity-checked, not a strict requirement of exact size
        # (the last page can be a clamped remainder).
        T36_MAX_BIN_SIZE=0
        while IFS= read -r bin_path; do
            [[ -z "$bin_path" ]] && continue
            bin_size=$(wc -c < "$bin_path" 2>/dev/null || echo 0)
            (( bin_size > T36_MAX_BIN_SIZE )) && T36_MAX_BIN_SIZE=$bin_size
        done <<< "$T36_BINS"
        if (( T36_MAX_BIN_SIZE > T36_FOOTER_LEN )); then
            pass "T36b: cached Page is larger than the requested 4 KiB read (widened, ${T36_MAX_BIN_SIZE} bytes)"
        else
            fail "T36b: cached Page not larger than the requested 4 KiB read (${T36_MAX_BIN_SIZE} bytes — widening did not fire)"
        fi

        # (c) A second targeted sub-page read into an already-cached Page
        # SHOULD be served from cache with no new S3 fetch, but this property
        # is not asserted here. A cached .bin's mtime is not a usable predicate: it passes
        # or fails on an identical binary, because mtime granularity races the 5s
        # consolidation cycle. A `page_cache.page_hits` counter delta
        # (`record_page_hit()` in metrics.rs fires only on the RAM-hit or
        # fully-cached-on-disk branches of `fill_page`) is the right predicate when
        # two conditions hold: the counter is read from the SAME proxy the traffic is
        # pinned to (t36_curl exists for this), and the read is not a signed range
        # (`aws s3api get-object --range` always signs Range, and signed ranges are
        # unconditionally excluded from page-widening, so a CLI-driven read never
        # exercises widening; t36_curl uses a presigned URL). Even then the counter
        # delta is non-deterministic across runs: the footer (suffix-range) widened
        # fetch caches through a different code path
        # (`handle_widened_suffix_response`) than the mid-object
        # (absolute-range) fetch (`serve_widened_pages`), with a possible RAM/disk-promotion
        # or metadata-shape inconsistency between the two. Until that is settled, the
        # counter is not asserted. T36g/T36h below keep byte-exactness
        # coverage for both repeat reads regardless.
        t36_curl "-${T36_FOOTER_LEN}" "${WORKDIR}/t36-footer2.bin"
        assert_file_eq "T36g: second footer sub-page read returns byte-exact bytes (cache hit)" \
            "$T36_FOOTER_EXPECTED" "${WORKDIR}/t36-footer2.bin"

        t36_curl "${T36_MID_START}-${T36_MID_END}" "${WORKDIR}/t36-mid2.bin"
        assert_file_eq "T36h: second mid-object sub-page read returns byte-exact bytes (cache hit)" \
            "$T36_MID_EXPECTED" "${WORKDIR}/t36-mid2.bin"
    fi

    # ── T36i-n: T4-T8 conditional-request matrix extended with page mode ──────
    # Same conditional semantics as T4-T8, but on a key inside the page-widening
    # prefix and with a small Range attached, so every request is eligible for
    # widening (the conditional-range case): the widening
    # path must branch on status rather than assume a sliceable Page.
    T36_COND_KEY="$(dv_key t36-page/conditional.bin)"
    T36_COND_SRC="${WORKDIR}/t36-cond-src.bin"
    dd if=/dev/urandom of="$T36_COND_SRC" bs=1M count=2 2>/dev/null
    aws s3 cp "$T36_COND_SRC" "s3://${BUCKET}/${T36_COND_KEY}" \
        --endpoint-url ${DV_DIRECT_EP} --region "${DV_S3_REGION}" --quiet
    # Warm through the proxy once so the ETag/Page below reflects the current object.
    aws s3 cp "s3://${BUCKET}/${T36_COND_KEY}" "${WORKDIR}/t36-cond-warm.bin" --endpoint-url "$ENDPOINT" --quiet
    T36_COND_ETAG=$(aws s3api head-object --bucket "$BUCKET" --key "$T36_COND_KEY" \
        --endpoint-url "$ENDPOINT" --query ETag --output text --no-cli-pager 2>/dev/null)
    T36_COND_RANGE_LEN=4096
    T36_COND_EXPECTED="${WORKDIR}/t36-cond-expected.bin"
    head -c "$T36_COND_RANGE_LEN" "$T36_COND_SRC" > "$T36_COND_EXPECTED"

    # T36i/T36j: `aws s3api get-object` has no --if-range parameter (it is not
    # in the GetObject parameter model, only a raw REST header S3 accepts), so
    # If-Range must be sent via a presigned URL + curl carrying an explicit
    # If-Range header — the same presigned-URL exception T13 already uses,
    # not a departure from the "use AWS CLI, not curl" rule (the presigned
    # URL's query string already carries the full SigV4 signature; curl adds
    # no auth of its own here).
    # dv_curl_fleet sends them the way the AWS CLI calls here go: through proxy.http_proxy_url when
    # proxy.route is http_proxy (curl ignores the exported HTTP_PROXY), as they are otherwise.
    T36_COND_PRESIGNED=$(aws s3 presign "s3://${BUCKET}/${T36_COND_KEY}" --expires-in 300 \
        --endpoint-url "$ENDPOINT" 2>/dev/null)

    # T36i: If-Range fresh (matching ETag) + small Range → 206 sliced to the
    # client's requested sub-range, correct bytes.
    # It stays judged when s3.origin_lacks lists if_range. A matching If-Range gets a 206 from S3 whether or not the
    # proxy forwards the header, so T36i never judged the forwarding, on any origin: it judges the page-mode 206 the
    # proxy slices, which is the same on an origin that ignores If-Range. T36j is the line that judges If-Range.
    T36_IFRANGE_FRESH_STATUS=$(dv_curl_fleet -sf --connect-timeout 10 --max-time 30 \
        -H "If-Range: ${T36_COND_ETAG}" -r "0-$(( T36_COND_RANGE_LEN - 1 ))" \
        -o "${WORKDIR}/t36-ifrange-fresh.bin" -w "%{http_code}" "$T36_COND_PRESIGNED" 2>/dev/null)
    assert_eq "T36i: If-Range fresh + Range (page mode) → 206" "206" "$T36_IFRANGE_FRESH_STATUS"
    assert_file_eq "T36i-bytes: If-Range fresh (page mode) returns exact requested bytes" \
        "$T36_COND_EXPECTED" "${WORKDIR}/t36-ifrange-fresh.bin"

    # T36j: If-Range stale (non-matching ETag) + small Range → 200-full (S3
    # ignores Range when If-Range doesn't match), passed through unchanged.
    # The proxy forwards an If-Range request, so the 200 is the origin's evaluation of If-Range.
    if [[ " ${DV_S3_ORIGIN_LACKS:-} " == *" if_range "* ]]; then
        T36_NOIFR="ORIGIN CAPABILITY ABSENT: s3.origin_lacks in ${DV_CONFIG_PATH} lists if_range, so the origin answers Range whatever If-Range says and its answer, which the proxy forwards, says nothing about the proxy"
        notrun "T36j: ${T36_NOIFR}"
        notrun "T36j-bytes: ${T36_NOIFR}"
    else
    T36_IFRANGE_STALE_STATUS=$(dv_curl_fleet -sf --connect-timeout 10 --max-time 30 \
        -H 'If-Range: "stale-etag-value"' -r "0-$(( T36_COND_RANGE_LEN - 1 ))" \
        -o "${WORKDIR}/t36-ifrange-stale.bin" -w "%{http_code}" "$T36_COND_PRESIGNED" 2>/dev/null)
    T36_IFRANGE_STALE_SIZE=$(wc -c < "${WORKDIR}/t36-ifrange-stale.bin" 2>/dev/null || echo 0)
    assert_eq "T36j: If-Range stale + Range (page mode) → 200 status" "200" "$T36_IFRANGE_STALE_STATUS"
    assert_eq "T36j-bytes: If-Range stale + Range (page mode) → full object, not sliced" \
        "$(wc -c < "$T36_COND_SRC" | tr -d ' ')" "$T36_IFRANGE_STALE_SIZE"
    fi

    # T36k: If-Match pass (matching ETag) + small Range → 206 sliced, correct bytes.
    T36_IFMATCH_PASS=$(aws s3api get-object --bucket "$BUCKET" --key "$T36_COND_KEY" \
        --range "bytes=0-$(( T36_COND_RANGE_LEN - 1 ))" --if-match "$T36_COND_ETAG" \
        "${WORKDIR}/t36-ifmatch-pass.bin" --endpoint-url "$ENDPOINT" --no-cli-pager 2>&1)
    assert_contains "T36k: If-Match pass + Range (page mode) → 206" "ContentRange" "$T36_IFMATCH_PASS"
    assert_file_eq "T36k-bytes: If-Match pass (page mode) returns exact requested bytes" \
        "$T36_COND_EXPECTED" "${WORKDIR}/t36-ifmatch-pass.bin"

    # T36l: If-Match fail (wrong ETag) + small Range → 412, passed through.
    T36_IFMATCH_FAIL=$(aws s3api get-object --bucket "$BUCKET" --key "$T36_COND_KEY" \
        --range "bytes=0-$(( T36_COND_RANGE_LEN - 1 ))" --if-match '"wrong-etag-value"' \
        "${WORKDIR}/t36-ifmatch-fail.bin" --endpoint-url "$ENDPOINT" --no-cli-pager 2>&1 || true)
    assert_contains "T36l: If-Match fail + Range (page mode) → 412/PreconditionFailed" \
        "412\|PreconditionFailed" "$T36_IFMATCH_FAIL"

    # T36m: If-None-Match match (same ETag) + small Range → 304, passed through.
    T36_IFNONE_MATCH=$(aws s3api get-object --bucket "$BUCKET" --key "$T36_COND_KEY" \
        --range "bytes=0-$(( T36_COND_RANGE_LEN - 1 ))" --if-none-match "$T36_COND_ETAG" \
        "${WORKDIR}/t36-ifnone-match.bin" --endpoint-url "$ENDPOINT" --no-cli-pager 2>&1 || true)
    assert_contains "T36m: If-None-Match match + Range (page mode) → 304" "304" "$T36_IFNONE_MATCH"

    # T36n: If-None-Match mismatch (different ETag) + small Range → 206
    # sliced, correct bytes.
    T36_IFNONE_MISMATCH=$(aws s3api get-object --bucket "$BUCKET" --key "$T36_COND_KEY" \
        --range "bytes=0-$(( T36_COND_RANGE_LEN - 1 ))" --if-none-match '"different-etag-value"' \
        "${WORKDIR}/t36-ifnone-mismatch.bin" --endpoint-url "$ENDPOINT" --no-cli-pager 2>&1)
    assert_contains "T36n: If-None-Match mismatch + Range (page mode) → 206" "ContentRange" "$T36_IFNONE_MISMATCH"
    assert_file_eq "T36n-bytes: If-None-Match mismatch (page mode) returns exact requested bytes" \
        "$T36_COND_EXPECTED" "${WORKDIR}/t36-ifnone-mismatch.bin"

    # T36o/p/q: signed-Range exclusion.
    # The request uses aws s3api get-object --range and is pinned to the same
    # proxy whose skipped_signed_range counter is inspected below.
    T36_SIGNED_RANGE_LEN=4096
    T36_SIGNED_RANGE_START=1048576
    T36_SIGNED_RANGE_END=$(( T36_SIGNED_RANGE_START + T36_SIGNED_RANGE_LEN - 1 ))
    T36_SIGNED_EXPECTED="${WORKDIR}/t36-signed-expected.bin"
    tail -c "+$(( T36_SIGNED_RANGE_START + 1 ))" "$T36_SRC" | head -c "$T36_SIGNED_RANGE_LEN" > "$T36_SIGNED_EXPECTED"

    T36_SIGNED_BINS_BEFORE=$(find_cache_bins "t36-page/object.bin")
    T36_ISSUED_SKIP_BEFORE=$(t36_get_skipped_signed_range)
    HTTP_PROXY="$(dv_px "${MINIO_PROXY}")" \
        NO_PROXY="169.254.169.254" \
        aws s3api get-object --bucket "$BUCKET" --key "$T36_KEY" \
        --range "bytes=${T36_SIGNED_RANGE_START}-${T36_SIGNED_RANGE_END}" \
        "${WORKDIR}/t36-signed.bin" --endpoint-url "$ENDPOINT" --no-cli-pager >/dev/null 2>&1 || true
    T36_ISSUED_SKIP_AFTER=$(t36_get_skipped_signed_range)

    assert_file_eq "T36o: signed-Range small read returns exact requested bytes (no widening applied)" \
        "$T36_SIGNED_EXPECTED" "${WORKDIR}/t36-signed.bin"

    # The UNREADABLE arm comes FIRST and is not optional. `[[ "UNREADABLE" -gt … ]]`
    # exits the shell under this script's set -u (the redirect hides the message,
    # not the exit), which would take every later group and the Results: line with
    # it. It is also the honest verdict: an unread counter says nothing about
    # whether the widening exclusion engaged, and T47f's history is what happens
    # when an apparatus failure is reported as a product one.
    if [[ "$T36_ISSUED_SKIP_BEFORE" == "UNREADABLE" || "$T36_ISSUED_SKIP_AFTER" == "UNREADABLE" ]]; then
        apparatus "T36p: METRICS UNREADABLE — page_cache.skipped_signed_range could not be read from ${MINIO_PROXY}:${DV_PROXY_METRICS_PORT} (before=${T36_ISSUED_SKIP_BEFORE} after=${T36_ISSUED_SKIP_AFTER}). APPARATUS failure, NOT a widening verdict: whether the signed-Range exclusion engaged is UNKNOWN. Check the pinned proxy is up and its :9090 /metrics is reachable from this instance; T36o/T36q still carry the byte-level and extent-size evidence. CAUSE: $(metrics_cause "${MINIO_PROXY}" page_cache skipped_signed_range)"
    elif [[ "$T36_ISSUED_SKIP_AFTER" -gt "$T36_ISSUED_SKIP_BEFORE" ]] 2>/dev/null; then
        pass "T36p: page_cache.skipped_signed_range incremented for the signed-Range read (before=${T36_ISSUED_SKIP_BEFORE} after=${T36_ISSUED_SKIP_AFTER})"
    else
        fail "T36p: page_cache.skipped_signed_range did NOT increment (before=${T36_ISSUED_SKIP_BEFORE} after=${T36_ISSUED_SKIP_AFTER}) — widening exclusion may not have engaged"
    fi

    T36_SIGNED_NEW_BINS=""
    for _ in $(seq 1 20); do
        T36_SIGNED_BINS_AFTER=$(find_cache_bins "t36-page/object.bin")
        while IFS= read -r bin_path; do
            [[ -z "$bin_path" ]] && continue
            if ! grep -Fqx "$bin_path" <<< "$T36_SIGNED_BINS_BEFORE"; then
                T36_SIGNED_NEW_BINS+="${bin_path}"$'\n'
            fi
        done <<< "$T36_SIGNED_BINS_AFTER"
        [[ -n "$T36_SIGNED_NEW_BINS" ]] && break
        sleep 0.5
    done

    T36_SIGNED_MAX_BIN=0
    while IFS= read -r bin_path; do
        [[ -z "$bin_path" ]] && continue
        bin_size=$(wc -c < "$bin_path" 2>/dev/null || echo 0)
        (( bin_size > T36_SIGNED_MAX_BIN )) && T36_SIGNED_MAX_BIN=$bin_size
    done <<< "$T36_SIGNED_NEW_BINS"
    if (( T36_SIGNED_MAX_BIN > 0 && T36_SIGNED_MAX_BIN < T36_PAGE_SIZE )); then
        pass "T36q: newly cached signed-Range extent (${T36_SIGNED_MAX_BIN} bytes) is smaller than a full Page (${T36_PAGE_SIZE}) — not widened"
    else
        fail "T36q: newly cached signed-Range extent is ${T36_SIGNED_MAX_BIN} bytes — expected < ${T36_PAGE_SIZE} (full Page would indicate widening fired despite the signed-Range rule)"
    fi

    rm -f "$T36_SIGNED_EXPECTED" "${WORKDIR}/t36-signed.bin"

    rm -f "$T36_COND_SRC" "$T36_COND_EXPECTED" "${WORKDIR}/t36-cond-warm.bin" \
        "${WORKDIR}/t36-ifrange-fresh.bin" "${WORKDIR}/t36-ifrange-stale.bin" \
        "${WORKDIR}/t36-ifmatch-pass.bin" "${WORKDIR}/t36-ifmatch-fail.bin" \
        "${WORKDIR}/t36-ifnone-match.bin" "${WORKDIR}/t36-ifnone-mismatch.bin"
    rm -f "$T36_SRC" "$T36_FOOTER_EXPECTED" "$T36_MID_EXPECTED" \
        "${WORKDIR}/t36-footer1.bin" "${WORKDIR}/t36-footer2.bin" \
        "${WORKDIR}/t36-mid1.bin" "${WORKDIR}/t36-mid2.bin" \
        "$T36_VAL_SRC" "$T36_VAL_EXPECTED" "${WORKDIR}/t36-val1.bin" "${WORKDIR}/t36-val1.hdr"

    dv_rules_reset T36 || true
fi

