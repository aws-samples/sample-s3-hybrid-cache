#!/usr/bin/env bash
# Runs the verification suite against this environment (compose.yaml) with verify.conf, from any directory:
#
#   export AWS_ACCESS_KEY_ID="$LOCAL_S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$LOCAL_S3_SECRET_KEY"
#   bash local/verify.sh [--allow-destructive] [--strict] [--only ID] [--expect-fail '...']
#
# run.sh itself routes every request that names the endpoint through the proxy (verify.conf's proxy.route is
# http_proxy: the AWS CLI by HTTP_PROXY, curl of a presigned URL by --proxy) and calls the AWS CLI only with an endpoint. This script adds a backstop for the second: AWS_ENDPOINT_URL_S3 names the S3 stand-in,
# so a call without an endpoint goes there rather than to AWS signed with the local test credentials. It refuses to run
# when the shell sets that variable to something else, or sets a proxy variable run.sh does not replace.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SUITE="$(dirname "$HERE")"
refuse() {
    echo "verify.sh: REFUSED: $*" >&2
    echo "verify.sh: the run did not start (exit 2)." >&2
    exit 2
}
# verify.conf's s3.direct_endpoint_url.
want_AWS_ENDPOINT_URL_S3=http://127.0.0.1:9100
if [[ -n "${AWS_ENDPOINT_URL_S3:-}" && "${AWS_ENDPOINT_URL_S3}" != "$want_AWS_ENDPOINT_URL_S3" ]]; then
    refuse "AWS_ENDPOINT_URL_S3 is '${AWS_ENDPOINT_URL_S3}'; this environment needs '${want_AWS_ENDPOINT_URL_S3}'. Unset it, or set it to that value."
fi
# run.sh replaces HTTP_PROXY, NO_PROXY and their lowercase forms. The HTTPS and ALL forms reach the direct calls and
# the monitoring probes, and AWS_ENDPOINT_URL would apply to any service whose own variable is unset.
for v in HTTPS_PROXY https_proxy ALL_PROXY all_proxy AWS_ENDPOINT_URL; do
    [[ -z "${!v:-}" ]] || refuse "${v} is set ('${!v}'); unset it in the shell that runs the suite."
done
for a in "$@"; do
    [[ "$a" != "--config" ]] || refuse "--config is fixed to local/verify.conf here; run run.sh itself for another file."
done
export AWS_ENDPOINT_URL_S3="$want_AWS_ENDPOINT_URL_S3"
unset DV_CONFIG_FILE
exec "$BASH" "${SUITE}/run.sh" --config "${HERE}/verify.conf" "$@"
