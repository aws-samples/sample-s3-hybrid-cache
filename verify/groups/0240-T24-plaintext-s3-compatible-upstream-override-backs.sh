# DV_GROUP=T24 DV_ORDER=0240 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T24
DV_ORDER=0240
DV_LINES=1
# ── T24: Plaintext S3-compatible upstream override (backs the GETTING_STARTED recipe) ──
# Validates the documented local-dev recipe (docs/GETTING_STARTED.md): fronting a
# plaintext S3-compatible store via scheme:http. A signed PUT/GET round-trip over
# plaintext HTTP on :9000 must succeed (valid SigV4 over HTTP — SigV4 signs the
# Host+path, not the scheme).
echo ""
echo "T24: plaintext S3-compatible upstream override (PUT/GET round-trip on :${MINIO_PORT})"
echo "  GROUP_START_EPOCH T24 $(date +%s)"
T24_SRC="${WORKDIR}/t24-src.txt"
# Precondition: a HEAD of origins.s3_compatible_bucket DIRECT to the plaintext server (lib/env.sh), not through the proxy.
T24_WHY="$(dv_origin_bucket_absent "${MINIO_PORT}")"
if [[ -n "$T24_WHY" ]]; then
    notrun "T24: PRECONDITION MISSING: ${T24_WHY}"
else
    T24_K="$(dv_key t24.txt)"
    echo "plaintext-minio-$(date +%s)" > "$T24_SRC"
    minio_aws "${MINIO_PORT}" s3 cp "$T24_SRC" "s3://${MINIO_BUCKET}/${T24_K}" >/dev/null 2>&1
    minio_aws "${MINIO_PORT}" s3 cp "s3://${MINIO_BUCKET}/${T24_K}" "${WORKDIR}/t24-get.txt" >/dev/null 2>&1 || true
    assert_file_eq "T24: plaintext S3-compatible PUT/GET round-trip on :${MINIO_PORT} (valid SigV4 over HTTP)" \
        "$T24_SRC" "${WORKDIR}/t24-get.txt"
    minio_aws "${MINIO_PORT}" s3 rm "s3://${MINIO_BUCKET}/${T24_K}" >/dev/null 2>&1 || true
fi
rm -f "$T24_SRC" "${WORKDIR}/t24-get.txt"

