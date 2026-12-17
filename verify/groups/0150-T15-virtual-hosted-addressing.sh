# DV_GROUP=T15 DV_ORDER=0150 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T15
DV_ORDER=0150
DV_LINES=3
# ── T15: Virtual-hosted addressing ───────────────────────────────────────────
echo ""
echo "T15: Virtual-hosted addressing (bucket.s3.region.amazonaws.com)"
echo "  GROUP_START_EPOCH T15 $(date +%s)"
# The Route 53 private zone carries a *.s3.<region>.amazonaws.com CNAME to the
# apex, which multi-value A-records across the proxies, so a virtual-hosted host
# resolves to the fleet. This group is the ONLY coverage of that addressing shape:
# every other group sends path-style.
#
# HOW TO FORCE IT, and why the obvious ways do not. Measured against botocore
# 2.36.9, for `aws s3api head-object --bucket B --key K`:
#
#   --endpoint-url http://B.s3.<region>.amazonaws.com
#       → http://B.s3.<region>.amazonaws.com/B/K   (bucket in host AND path)
#   --endpoint-url http://s3.<region>.amazonaws.com
#       → http://s3.<region>.amazonaws.com/B/K     (plain path-style)
#   --endpoint-url http://s3.<region>.amazonaws.com + s3.addressing_style=virtual
#       → http://B.s3.<region>.amazonaws.com/K     (genuine virtual-hosted)
#
# Only the third is virtual-hosted. Supplying a custom --endpoint-url makes
# botocore fall back to path-style regardless of the bucket being DNS-compatible,
# and there is no CLI flag for this — the addressing style is read from the shared
# config file's `s3` section, so this group writes a throwaway config that inherits
# the real one and appends the override.
#
# WHY T15a HAS NO FALLBACK. The first shape above with --no-sign-request is guaranteed to 403
# against a private bucket, and falling through a `||` to the second shape would assert under
# the name "virtual-hosted or path-style HEAD" while measuring path-style, which T1-T14 already
# cover. The assertion is single-armed with no fallback, and
# T15a asserts the addressing shape itself so it cannot silently degrade.
T15_VH_HOST="${BUCKET}.${DV_ENDPOINT_HOST}"
# Self-contained rather than a copy of the host config with the override
# appended: botocore parses the config with RawConfigParser, which rejects a
# duplicate [default] section outright, so appending would break on any host
# whose config already has one. Credentials come from the instance profile via
# IMDS and are unaffected by AWS_CONFIG_FILE, and every invocation below passes
# --region explicitly, so nothing else is needed here. AWS_PROFILE is UNSET via
# `env -u` so a profile set in the environment cannot bypass this [default]
# section — T15a would catch that, but failing to apply is not worth diagnosing
# twice. It must be `env -u` and not `AWS_PROFILE=`: an empty value is a profile
# NAME of "", and the CLI rejects it with "The config profile () could not be
# found", which fails all three assertions for a reason unrelated to addressing.
T15_CFG="${WORKDIR}/t15-aws-config"
printf '[default]\nregion = %s\ns3 =\n    addressing_style = virtual\n' "$DV_S3_REGION" > "$T15_CFG"

# Own fixture, seeded DIRECT to S3 over the dualstack endpoint. T1_KEY is a
# shared 100 MiB object with no local copy to compare against, and seeding
# through the proxy would write-through cache the object under whatever key the
# path-style PUT produces — leaving a virtual-hosted GET's byte-exactness
# entangled with a cache-key question this group does not claim to answer.
T15_SRC="${WORKDIR}/t15-src.bin"
T15_OUT="${WORKDIR}/t15-vh.bin"
# A bucket name cannot go in front of an IP address, so the AWS CLI sends path-style whatever it is told: T15b and T15c
# would judge path-style requests, which every other group covers, under a virtual-hosted name. All three lines read
# NOT-RUN then, and the group sends nothing.
if dv_is_ip_literal "$DV_ENDPOINT_HOST" || dv_is_ip_literal "$DV_DIRECT_HOST"; then
    T15_WHY="proxy.endpoint_url's host (${DV_ENDPOINT_HOST}) or s3.direct_endpoint_url's host (${DV_DIRECT_HOST}) in ${DV_CONFIG_PATH} is an IP address, so no request can be virtual-hosted; give both a DNS name to run it"
    notrun "T15a: PRECONDITION MISSING: ${T15_WHY}"
    notrun "T15b: PRECONDITION MISSING: ${T15_WHY}"
    notrun "T15c: PRECONDITION MISSING: ${T15_WHY}"
else
    T15_KEY="$(dv_key t15-vhost.bin)"
    dd if=/dev/urandom of="$T15_SRC" bs=1M count=4 2>/dev/null
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$T15_SRC" "s3://${BUCKET}/${T15_KEY}" \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet 2>/dev/null

    # T15a: prove the request really is virtual-hosted before believing any result
    # from it. --debug prints the prepared request URL; assert the bucket is in the
    # HOST and absent from the path. Without this, a botocore change that reverted to
    # path-style would leave T15b passing and the group silently vacuous again — which
    # is exactly how this group spent its first months.
    T15_URL=$(env -u AWS_PROFILE AWS_CONFIG_FILE="$T15_CFG" aws s3api head-object --bucket "$BUCKET" --key "$T15_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --debug 2>&1 \
        | grep -oE "url=http://[^,]+" | head -1 | sed 's/^url=//')
    if [[ "$T15_URL" == "http://${T15_VH_HOST}${DV_ENDPOINT_PORT_SUFFIX}/"* && "$T15_URL" != *"/${BUCKET}/"* ]]; then
        pass "T15a: the request is genuinely virtual-hosted — bucket in the host, not the path (${T15_URL%%\?*})"
    else
        fail "T15a: addressing is NOT virtual-hosted, so T15b/T15c below prove nothing about it — url='${T15_URL%%\?*}' (expected host ${T15_VH_HOST}${DV_ENDPOINT_PORT_SUFFIX} and no /${BUCKET}/ path segment)"
    fi

    # T15b: a SIGNED virtual-hosted HEAD through the proxy. Signed, not
    # --no-sign-request: the bucket is private, so an unsigned request cannot
    # distinguish "the proxy mishandled virtual-hosted addressing" from "S3 refused an
    # anonymous caller".
    T15_HEAD=$(env -u AWS_PROFILE AWS_CONFIG_FILE="$T15_CFG" aws s3api head-object --bucket "$BUCKET" --key "$T15_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" 2>&1)
    assert_contains "T15b: signed virtual-hosted HEAD through the proxy returns ContentLength" \
        "ContentLength" "$T15_HEAD"

    # T15c: a virtual-hosted GET returns the object byte-exact. The old T15b
    # downloaded via path-style, which is the addressing shape T1-T14 already cover;
    # the point here is that the bytes survive the virtual-hosted path.
    env -u AWS_PROFILE AWS_CONFIG_FILE="$T15_CFG" aws s3 cp "s3://${BUCKET}/${T15_KEY}" "$T15_OUT" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null || true
    if [[ -f "$T15_OUT" ]]; then
        assert_file_eq "T15c: virtual-hosted GET through the proxy returns the object byte-exact" \
            "$T15_SRC" "$T15_OUT"
    else
        fail "T15c: virtual-hosted GET produced no output file"
    fi
fi
rm -f "$T15_SRC" "$T15_OUT" "$T15_CFG"

