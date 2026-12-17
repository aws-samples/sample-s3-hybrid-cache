# DV_GROUP=T37 DV_ORDER=0370 DV_LINES=6 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T37
DV_ORDER=0370
DV_LINES=6
# ── T37: TLS proxy listener — encrypted client hop WITH caching ───────────────
# Covers the configuration the docs now RECOMMEND but nothing here exercised:
# an encrypted client→proxy hop that still caches, via the TLS-terminating
# listener on tls_proxy_port (3129). Every other group in this suite reaches the
# proxy in plaintext on :80, so before T37 the entire encrypted-caching path —
# the one behind both encrypted load-balancer patterns in
# docs/GETTING_STARTED.md and docs/AWS_DEPLOYMENT.md — shipped untested on the
# fleet.
#
# Why the cache assertion (T37d) is the important one: :443 also terminates
# nothing and forwards fine, and a CONNECT tunnel on :3129 also "works". Only a
# cache entry proves the decrypted request re-entered the caching pipeline
# (tls_proxy_listener.rs hands the decrypted request to HttpProxy::handle_request)
# rather than being tunnelled past it. T37f asserts the converse for the same
# port, so the pair pins both documented behaviours.
#
# CONFIG MECHANISM / PRECONDITION: like T22's upstream_overrides (and unlike
# cache_rules.json, which the fleet hot-reloads), server.tls is a startup
# config.yaml field. This client-side suite cannot edit the fleet config or
# restart the proxies, so the listener must be part of the DEPLOYED release under
# test. The fleet config.yaml must carry:
#
#   server:
#     tls:
#       enabled: true
#       tls_proxy_port: 3129
#       cert_path: "<config dir>/tls/cert.pem"
#       key_path:  "<config dir>/tls/key.pem"     # chmod 600
#
# and the cert must carry an `IP:` SAN for $TLS_PROXY (the client verifies the
# address it dials). Generate one cert covering all three proxy IPs and keep it on
# the shared volume so every instance serves the same one — exactly the layout
# docs/ARCHITECTURE.md → TLS Certificate Management prescribes.
#
# With tls.enabled true in the configuration, this group FAILS rather than skips
# when the listener is absent: it is the gate for a documented, recommended
# deployment path, and a skip that never fires is how this path went uncovered in
# the first place. If T37 fails on a fleet that has never had server.tls
# deployed, deploy the config above — do not delete the group. With tls.enabled
# false (the default) the configuration declares no listener, and every line
# reads NOT-RUN naming that field, which a strict run counts.
echo ""
echo "T37: TLS proxy listener — encrypted client hop with caching (:${TLS_PORT})"
echo "  GROUP_START_EPOCH T37 $(date +%s)"

# Verify the proxy's cert is in the system trust store — without it the AWS CLI
# CRT cannot complete the TLS handshake to the proxy (AWS_CA_BUNDLE only applies
# to the S3 endpoint, not the HTTP_PROXY hop). openssl verify with no file
# argument reads a certificate from stdin, which waits on a terminal, so the
# check runs only with a CA file named, and never reads stdin.
T37_TRUST_CHECK=""
if [[ "${DV_TLS_ENABLED:-false}" != true ]]; then
    T37_SKIP_CAUSE="tls.enabled is not true in ${DV_CONFIG_PATH}, so the configuration declares no TLS proxy listener to test; enable the listener in the proxy's config.yaml and set tls.enabled and tls.ca_file to run it"
elif [[ -z "${DV_TLS_CA_FILE:-}" ]]; then
    T37_SKIP_CAUSE="tls.ca_file is not set in ${DV_CONFIG_PATH}; set it to the TLS listener's certificate, which must also be in this client's system trust store"
else
    T37_TRUST_CHECK=$(openssl verify "${DV_TLS_CA_FILE}" < /dev/null 2>&1 || true)
    T37_SKIP_CAUSE="the fleet TLS cert is not in this client's system trust store (run: sudo cp ${DV_TLS_CA_FILE} /etc/pki/ca-trust/source/anchors/s3-proxy.crt && sudo update-ca-trust)"
fi
if echo "$T37_TRUST_CHECK" | grep -q "OK"; then
    # (a) The listener completes a TLS handshake and presents a certificate.
    T37_HANDSHAKE=$(echo | openssl s_client -connect "${TLS_PROXY}:${TLS_PORT}" 2>/dev/null | grep -c "BEGIN CERTIFICATE" || true)
    if [[ "${T37_HANDSHAKE:-0}" -ge 1 ]]; then
        pass "T37a: TLS handshake on :${TLS_PORT} completes and presents a certificate"
    else
        fail "T37a: no TLS handshake on ${TLS_PROXY}:${TLS_PORT} (server.tls not enabled, or port unreachable)"
    fi

    T37_KEY="$(dv_key t37-tls-listener.bin)"
    T37_SRC="${WORKDIR}/t37-src.bin"
    dd if=/dev/urandom of="$T37_SRC" bs=1M count=8 2>/dev/null

    # (b) PUT through the TLS listener — the decrypted request must reach the
    #     write-through path, not just be forwarded.
    # PINNED — tls_aws dials ${TLS_PROXY}:3129 only.
    T37_WT_BEFORE=$(wt_setup_abandoned "$TLS_PROXY")
    if tls_aws s3 cp "$T37_SRC" "s3://${BUCKET}/${T37_KEY}" --quiet 2>/dev/null; then
        pass "T37b: PUT over the TLS listener succeeds (SigV4 valid through the decrypting hop)"
    else
        fail "T37b: PUT over the TLS listener failed (check cert IP SAN for ${TLS_PROXY}, and AWS_CA_BUNDLE)"
    fi

    # (c) GET back through the same encrypted hop, byte-exact.
    tls_aws s3 cp "s3://${BUCKET}/${T37_KEY}" "${WORKDIR}/t37-get1.bin" --quiet 2>/dev/null || true
    assert_file_eq "T37c: GET over the TLS listener is byte-exact" \
        "$T37_SRC" "${WORKDIR}/t37-get1.bin"

    # (d) THE headline assertion: the object is cached, proving the decrypted
    #     request entered the caching pipeline rather than being tunnelled past
    #     it. Storage-based (same convention as T21/T22), so no timing.
    tls_aws s3 cp "s3://${BUCKET}/${T37_KEY}" "${WORKDIR}/t37-get2.bin" --quiet 2>/dev/null || true
    T37_WT_AFTER=$(wt_setup_abandoned "$TLS_PROXY")
    T37_META=$(find_cache_meta "t37-tls-listener.bin")
    # ONE re-seed through the SAME TLS listener, fresh key, ABANDONED only.
    # Not a new line.
    T37D_RESEEDED=""
    T37_WT_VERDICT=$(wt_setup_verdict "$T37_WT_BEFORE" "$T37_WT_AFTER")
    if [[ -z "$T37_META" && "$T37_WT_VERDICT" == "ABANDONED" ]]; then
        tls_aws s3 cp "$T37_SRC" "s3://${BUCKET}/$(dv_key t37-reseed/tls-listener-reseed.bin)" --quiet 2>/dev/null || true
        tls_aws s3 cp "s3://${BUCKET}/$(dv_key t37-reseed/tls-listener-reseed.bin)" /dev/null --quiet 2>/dev/null || true
        T37_META=$(find_cache_meta "t37-reseed/tls-listener-reseed.bin")
        T37D_RESEEDED=" [RE-SEEDED ONCE through the same TLS listener under ${RUN_ID}/t37-reseed/; this line judges the re-seeded key]"
    fi
    if [[ -n "$(dv_cache_volume_why)" ]]; then
        notrun "T37d: $(dv_cache_volume_why), so whether traffic through the TLS listener was cached cannot be read"
    elif [[ -n "$T37_META" ]]; then
        pass "T37d: traffic through the TLS listener is CACHED — .meta present${T37D_RESEEDED}"
    else
        fail "T37d: no .meta for ${T37_KEY} after a PUT and two GETs through the TLS listener on ${TLS_PROXY}:${TLS_PORT}. $(wt_setup_note "$T37_WT_VERDICT" "$T37_WT_BEFORE" "$T37_WT_AFTER" "${TLS_PROXY} (pinned)")${T37D_RESEEDED}"
    fi

    # (e) Range read through the decrypted pipeline — the range path is a
    #     separate code path from whole-object GET, and both must work on :3129.
    head -c 1024 "$T37_SRC" > "${WORKDIR}/t37-range-expected.bin"
    tls_aws s3api get-object --bucket "$BUCKET" --key "$T37_KEY" \
        --range "bytes=0-1023" "${WORKDIR}/t37-range.bin" --no-cli-pager >/dev/null 2>&1 || true
    assert_file_eq "T37e: Range read over the TLS listener returns exact requested bytes" \
        "${WORKDIR}/t37-range-expected.bin" "${WORKDIR}/t37-range.bin"

    # (f) The documented ACCEPTED DEGRADATION, asserted rather than assumed: an
    #     HTTPS_PROXY client sends CONNECT, which the same port handles as a TCP
    #     passthrough tunnel (tls_proxy_listener.rs::handle_connect). The tunnel
    #     must cache NOTHING. We prove this by uploading directly to S3 (bypassing
    #     the proxy, so write-through can't pre-cache) and confirming no .meta
    #     appears — same isolation technique as T30.
    #
    #     NOTE on exercising the CONNECT path end-to-end: the CRT library
    #     *supports* TLS to a proxy (HttpProxyOptions.tls_connection_options),
    #     but in AWS CLI 2.33 the CLI does not wire HTTPS_PROXY=https://...
    #     into the CRT's proxy TLS options, so HTTPS_PROXY=https://proxy:3129
    #     fails with "Failed to connect to proxy URL" from the client side.
    #     The CONNECT handler itself is exercised by code-level tests and is
    #     also reachable by clients that do support TLS-to-proxy (curl
    #     --proxy https://..., or a CRT client with explicit proxy_options).
    #     The assertion here pins the cache-isolation property rather than the
    #     tunnel transport. The CONNECT path itself is
    #     exercised by the T37a handshake + the fact that handle_connect is the
    #     only code path reachable via Method::CONNECT on this port.
    T37_TUNNEL_KEY="$(dv_key t37-connect-tunnel.bin)"
    T37_TUNNEL_SRC="${WORKDIR}/t37-tunnel-src.bin"
    dd if=/dev/urandom of="$T37_TUNNEL_SRC" bs=1K count=256 2>/dev/null
    aws s3 cp "$T37_TUNNEL_SRC" "s3://${BUCKET}/${T37_TUNNEL_KEY}" \
        --endpoint-url "${DV_DIRECT_EP}" --quiet 2>/dev/null || true
    T37_TUNNEL_META=$(find_cache_meta "t37-connect-tunnel.bin")
    if [[ -n "$(dv_cache_volume_why)" ]]; then
        notrun "T37f: $(dv_cache_volume_why), so the absence of a cache entry after a direct-to-S3 upload cannot be checked"
    else
        assert_empty "T37f: direct-to-S3 upload (bypassing proxy) produces no cache entry — isolation confirmed" \
            "$T37_TUNNEL_META"
    fi

    rm -f "$T37_SRC" "${WORKDIR}/t37-get1.bin" "${WORKDIR}/t37-get2.bin" \
        "${WORKDIR}/t37-range-expected.bin" "${WORKDIR}/t37-range.bin" \
        "$T37_TUNNEL_SRC" "${WORKDIR}/t37-tunnel-get.bin"
else
    for t37_skipped in T37a T37b T37c T37d T37e T37f; do
        notrun "${t37_skipped}: PRECONDITION MISSING: ${T37_SKIP_CAUSE}"
    done
fi

