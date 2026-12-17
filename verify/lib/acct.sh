# >>> HELPERS ACCT (shared by T77-T81; DV_ONLY_GROUP=T77..T81 evaluates HELPERS STAGING and then this block first)
# Fixtures for the accounting groups. DIRECT_EP is the endpoint for requests that must NOT pass through a proxy: the
# private hosted zones resolve s3.<region>.amazonaws.com to the proxies, and the dualstack name has no zone.
ACCT_DIRECT_EP="${ACCT_DIRECT_EP:-${DV_DIRECT_EP}}"
ACCT_ACCESS_LOG_DIR="${ACCT_ACCESS_LOG_DIR:-${DV_ACCESS_LOG_DIR}}"
# acct_metric HOST SECTION FIELD — an integer, ABSENT (the section parses and does not publish the field: the binary predates it),
# or UNREADABLE. Never a non-numeric word other than those two; callers string-guard before arithmetic.
acct_metric() {
    local raw
    raw=$(curl -sf --connect-timeout 2 --max-time 15 "$(dv_metrics_url "${1}")" 2>/dev/null | python3 -c "
import sys, json
try:
    d = json.load(sys.stdin)
    s = d[sys.argv[1]]
    if sys.argv[2] not in s:
        print('ABSENT')
    else:
        print(int(s[sys.argv[2]]))
except Exception:
    print('UNREADABLE')
" "$2" "$3" 2>/dev/null || echo UNREADABLE)
    case "$raw" in
        ABSENT) echo ABSENT ;;
        *) metric_sentinel "$raw" ;;
    esac
}
# acct_presign KEY — a presigned GET URL for BUCKET/KEY addressed at the S3 host the proxy sees.
acct_presign() {
    aws s3 presign "s3://${BUCKET}/$(dv_scope "${1}")" --expires-in 7200 --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" 2>/dev/null
}
# <<< HELPERS ACCT
