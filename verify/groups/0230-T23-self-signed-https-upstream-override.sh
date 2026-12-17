# DV_GROUP=T23 DV_ORDER=0230 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T23
DV_ORDER=0230
DV_LINES=2
# ── T23: Self-signed HTTPS upstream override ─────
# Exercises the two HTTPS override modes end to end against a real S3-compatible
# origin presenting a SELF-SIGNED cert — the case real S3 cannot provide
# (its cert is publicly trusted), and the documented "self-signed store in a
# trusted network" use case. The differential is the proof: the SAME self-signed
# cert is accepted by the first server of origins.s3_compatible_tls_endpoints (validate_tls:false
# → TlsUnvalidated, accept-any verifier) and rejected by the second (validate_tls:true
# → TlsValidated, system-roots verification) with a non-retryable 400
# UpstreamTLSValidationFailed and no downgrade. Requires the S3-compatible servers running and
# the proxies' config carrying an upstream_overrides entry for each: the first
# (https, validate_tls false), the second (https, validate_tls true).
# PRECONDITION. Both servers are probed DIRECT (lib/env.sh dv_origin_bucket_absent with tls: HTTPS without verifying
# their self-signed certificate), never through the proxy, so a proxy that wrongly answers 404 still fails T23.
echo ""
echo "T23: self-signed HTTPS upstream override (TlsUnvalidated accept vs TlsValidated reject)"
echo "  GROUP_START_EPOCH T23 $(date +%s)"
T23_SRC="${WORKDIR}/t23-src.txt"
if [[ -z "${MINIO_TLS_ACCEPT:-}" ]]; then
    T23_WHY="origins.s3_compatible_tls_endpoints is not set in ${DV_CONFIG_PATH} (two HOST:PORT: the self-signed TLS server the proxy reaches with validate_tls false, then the one with validate_tls true)"
else
    T23_WHY="$(dv_origin_bucket_absent "$MINIO_TLS_ACCEPT" tls)"
    [[ -n "$T23_WHY" ]] || T23_WHY="$(dv_origin_bucket_absent "$MINIO_TLS_REJECT" tls)"
fi
if [[ -n "$T23_WHY" ]]; then
    notrun "T23a: PRECONDITION MISSING: ${T23_WHY}"
    notrun "T23b: PRECONDITION MISSING: ${T23_WHY}"
else
    # (a) validate_tls:false (MINIO_TLS_ACCEPT): the accept-any verifier accepts the self-signed cert, so a signed PUT/GET
    #     round-trip succeeds over HTTPS. (b) validate_tls:true (MINIO_TLS_REJECT): the same cert fails system-roots verification;
    #     the proxy returns a non-retryable 400 UpstreamTLSValidationFailed and never downgrades.
    T23_K="$(dv_key t23.txt)"; T23_KV="$(dv_key t23-val.txt)"
    echo "tls-unvalidated-$(date +%s)" > "$T23_SRC"
    minio_aws "$MINIO_TLS_ACCEPT" s3 cp "$T23_SRC" "s3://${MINIO_BUCKET}/${T23_K}" >/dev/null 2>&1
    minio_aws "$MINIO_TLS_ACCEPT" s3 cp "s3://${MINIO_BUCKET}/${T23_K}" "${WORKDIR}/t23-get.txt" >/dev/null 2>&1 || true
    assert_file_eq "T23a: TlsUnvalidated (validate_tls:false) PUT/GET round-trip over self-signed HTTPS" \
        "$T23_SRC" "${WORKDIR}/t23-get.txt"
    T23_VAL_OUT=$(minio_aws "$MINIO_TLS_REJECT" s3 cp "$T23_SRC" "s3://${MINIO_BUCKET}/${T23_KV}" 2>&1 || true)
    assert_contains "T23b: TlsValidated (validate_tls:true) rejects the self-signed cert (UpstreamTLSValidationFailed)" \
        "UpstreamTLSValidationFailed" "$T23_VAL_OUT"
    minio_aws "$MINIO_TLS_ACCEPT" s3 rm "s3://${MINIO_BUCKET}/${T23_K}" >/dev/null 2>&1 || true
fi
rm -f "$T23_SRC" "${WORKDIR}/t23-get.txt"

