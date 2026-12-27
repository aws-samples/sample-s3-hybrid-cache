# DV_GROUP=T72 DV_ORDER=0670 DV_LINES=9 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T72
DV_ORDER=0670
DV_LINES=9
# >>> GROUP T72 (selectable alone: DV_ONLY_GROUP=T72; the selector near the top extracts exactly this block)
# ── T72: a malformed Host header is refused with 400, and a quote in the path cannot break an access-log record ──
echo ""
echo "T72: Host validation (400) and access-log escaping of a quote in the request path"
echo "  GROUP_START_EPOCH T72 $(date +%s)"
# PREDICATE (3.0.2 and later; 3.0.1 has neither the check nor the escaping). validate_host_header
#   (src/http_proxy.rs:2988) answers 400 when parse_host_header (src/http_proxy.rs:2850) refuses the value; the 3.0.2 rule is RFC 3986
#   reg-name / dotted IPv4 / [IPv6]. T72b-e send a Host holding a space, a double quote, a tab and `[a"b]` and read the status line: 400.
#   T72f sends `my_bucket.s3...` (an underscore is legal reg-name) and reads that it is NOT refused. T72g/T72h/T72i read the access-log
#   record the proxy wrote. 3.0.2 writes it through format_entry (src/logging.rs:573): the request URI (:575, field 8), bucket_owner
#   (:582, field 1) and bucket (:583, field 2) go through sanitize_log_field (src/logging.rs:1330), which escapes `"` as `\"`. The record
#   has 25 logical fields (the documented count; a bracketed timestamp, quoted strings and bare tokens each count once). T72g/T72h put the
#   quote in the KEY under the real bucket and read the count and field 8. T72i puts it in the BUCKET segment of a path-style request and
#   reads fields 1 and 2 (for path-style both come from the path). It is a separate request because a quote in the bucket segment was
#   logged in some runs and not in others on 3.0.1. From 3.1.1 create_access_log_entry (src/logging.rs) takes both fields from
#   parse_s3_uri_for_host, which writes the bucket as its cache key spells it: every character other than a letter, a digit or
#   -._~ is percent-encoded, so the quote is written %22 and both fields must equal t72bq<run>%22x exactly. 3.0.2 to 3.1.0 escape
#   it as \" instead, which T72i reads as a FAIL.
# RAW SOCKET, deliberately: the AWS CLI cannot send an invalid Host. Requests are unsigned; the proxy classifies Host before S3 sees it.
# UNREADABLE SAFE: an unreadable status line is APPARATUS only when the control request (T72a) also failed; otherwise it is a FAIL
#   that prints what came back (a forwarded invalid host may hang until the 10 s read bound).
# The access-log poll runs up to 60 s and sends a harmless request every 7 s. At 3.0.1 and 3.0.2 a buffered record is written only when a LATER
#   request arrives after access_log_flush_interval (5 s), not by a timer: the first T72 runs missed records that were on disk minutes
#   later, and the records appeared at the next run's first request. Without the nudge the group is the last request and reads nothing.
# FIXED LINE COUNT: nine (T72a-T72i) in every state.
# RUN ALONE: DV_ONLY_GROUP=T72 bash deployment-verification.sh
T72_PROXY="${T72_PROXY:-${MINIO_PROXY}}"
T72_ACCESS_DIR="${T72_ACCESS_DIR:-${DV_ACCESS_LOG_DIR}}"
t72_raw() {
    # t72_raw HOST REQUEST-TARGET: print the first response line (empty on connect failure or a 10 s silence).
    local fd
    { exec {fd}<>"/dev/tcp/${T72_PROXY}/${DV_PROXY_PORT}"; } 2>/dev/null || return 0
    printf 'GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n' "$2" "$1" >&${fd} 2>/dev/null
    timeout 10 head -n1 <&${fd} 2>/dev/null | tr -d '\r'
    exec {fd}>&-
}
t72_check_400() {
    # t72_check_400 ID DESCRIPTION HOST
    local id="$1" desc="$2" host="$3" line
    if [[ "$T72_CTL_OK" != "yes" ]]; then
        apparatus "${id}: T72a control failed (no HTTP status from the raw socket); the product verdict is UNKNOWN"
        return
    fi
    line=$(t72_raw "$host" "/${BUCKET}/${RUN_ID}/t72-host")
    if [[ "$line" == HTTP/1.1\ 400* ]]; then
        pass "${id}: ${desc} is refused with 400 (src/http_proxy.rs:2988 validate_host_header via :2850 parse_host_header) [${line}]"
    else
        fail "${id}: ${desc} was FORWARDED, not refused: status line '${line:-<none within 10s>}' (src/http_proxy.rs:2988 should answer 400)"
    fi
}
T72_CTL_LINE=$(t72_raw "${DV_ENDPOINT_HOST}" "/${BUCKET}/${RUN_ID}/t72-control")
if [[ "$T72_CTL_LINE" == HTTP/1.1\ * ]]; then
    T72_CTL_OK=yes
    pass "T72a: control: a well-formed Host gets an HTTP status from ${T72_PROXY}:${DV_PROXY_PORT} over a raw socket [${T72_CTL_LINE}]"
else
    T72_CTL_OK=no
    apparatus "T72a: control: no HTTP status line from ${T72_PROXY}:${DV_PROXY_PORT} over a raw socket (got '${T72_CTL_LINE}'); the product verdict for T72 is UNKNOWN"
fi
t72_check_400 T72b "a Host holding a space" "bad host"
t72_check_400 T72c "a Host holding a double quote" 'bad"host'
t72_check_400 T72d "a Host holding a tab" $'bad\thost'
t72_check_400 T72e "a bracketed Host holding a quote" '[a"b]'
if [[ "$T72_CTL_OK" != "yes" ]]; then
    apparatus "T72f: T72a control failed; the product verdict is UNKNOWN"
else
    T72_LEGAL=$(t72_raw "my_bucket.${DV_ENDPOINT_HOST}" "/${RUN_ID}/t72-legal")
    if [[ "$T72_LEGAL" == HTTP/1.1\ * && "$T72_LEGAL" != HTTP/1.1\ 400* ]]; then
        pass "T72f: a legal reg-name Host with an underscore is not refused (src/http_proxy.rs:2850 parse_host_header) [${T72_LEGAL}]"
    else
        fail "T72f: a legal reg-name Host with an underscore (my_bucket.${DV_ENDPOINT_HOST}) got '${T72_LEGAL:-<none within 10s>}'; it must be forwarded, not refused with 400"
    fi
fi
if [[ "$T72_CTL_OK" != "yes" ]]; then
    apparatus "T72g: T72a control failed; the product verdict is UNKNOWN"
    apparatus "T72h: T72a control failed; the product verdict is UNKNOWN"
    apparatus "T72i: T72a control failed; the product verdict is UNKNOWN"
else
    T72_TOKEN="t72q${RUN_ID}"
    t72_raw "${DV_ENDPOINT_HOST}" "/${BUCKET}/${T72_TOKEN}\"/obj\"1" >/dev/null
    T72_REC=""
    for t72_i in $(seq 1 60); do
        T72_REC=$(grep -rhF "$RUN_ID" "$T72_ACCESS_DIR" 2>/dev/null | grep -F "t72q" | grep -F "obj" | head -1)
        [[ -n "$T72_REC" ]] && break
        # A buffered record is written when a LATER request arrives after the flush interval, so nudge with a harmless request.
        (( t72_i % 7 == 0 )) && t72_raw "${DV_ENDPOINT_HOST}" "/${BUCKET}/${RUN_ID}/t72-nudge" >/dev/null
        sleep 1
    done
    if [[ -z "$T72_REC" ]]; then
        apparatus "T72g: no access-log record naming ${T72_TOKEN} appeared under ${T72_ACCESS_DIR} within 60 s; the product verdict is UNKNOWN"
        apparatus "T72h: no access-log record to inspect (see T72g); the product verdict is UNKNOWN"
    else
        T72_PARSE=$(python3 -c "
import re, sys
line = sys.argv[1]
f = re.findall(r'\[[^\]]*\]|\"(?:\\\\.|[^\"\\\\])*\"|\S+', line)
esc = lambda i: 'yes' if len(f) >= i and '\\\\\"' in f[i-1] else 'no'
print(len(f), esc(1), esc(2), esc(8))
" "$T72_REC" 2>/dev/null || echo "UNREADABLE")
        read -r T72_N T72_E1 T72_E2 T72_E8 <<< "$T72_PARSE"
        if [[ "$T72_PARSE" == "UNREADABLE" ]]; then
            apparatus "T72g: the record parser failed; the product verdict is UNKNOWN"
            apparatus "T72h: the record parser failed; the product verdict is UNKNOWN"
        else
            if [[ "$T72_N" == "25" ]]; then
                pass "T72g: the access-log record for a path holding a quote has the documented 25 fields (format_entry, src/logging.rs:573)"
            else
                fail "T72g: the access-log record for a path holding a quote parses to ${T72_N} logical fields, not the documented 25 (format_entry, src/logging.rs:573 / sanitize_log_field :1330); record: ${T72_REC:0:300}"
            fi
            if [[ "$T72_E8" == "yes" ]]; then
                pass "T72h: field 8 (the request URI) of the record holds the escaped quote \\\" (sanitize_log_field, src/logging.rs:1330, applied at :575)"
            else
                fail "T72h: UNESCAPED: the quote in the request path is not escaped in field 8 (escaped: field8=${T72_E8}; sanitize_log_field src/logging.rs:1330); record: ${T72_REC:0:300}"
            fi
        fi
    fi
    # T72i: a quote in the BUCKET segment of a path-style request. Reads fields 1 (bucket_owner) and 2 (bucket), src/logging.rs:582-583,
    #   and expects each to be the percent-encoded bucket (see the PREDICATE above).
    T72I_WANT="t72bq${RUN_ID}%22x"
    T72I_TOKEN="t72bq${RUN_ID}"
    t72_raw "${DV_ENDPOINT_HOST}" "/${T72I_TOKEN}\"x/bobj" >/dev/null
    T72I_REC=""
    for t72_i in $(seq 1 60); do
        T72I_REC=$(grep -rhF "$RUN_ID" "$T72_ACCESS_DIR" 2>/dev/null | grep -F "t72bq" | grep -F "bobj" | head -1)
        [[ -n "$T72I_REC" ]] && break
        (( t72_i % 7 == 0 )) && t72_raw "${DV_ENDPOINT_HOST}" "/${BUCKET}/${RUN_ID}/t72-nudge" >/dev/null
        sleep 1
    done
    if [[ -z "$T72I_REC" ]]; then
        apparatus "T72i: no access-log record naming ${T72I_TOKEN} appeared under ${T72_ACCESS_DIR} within 60 s; the product verdict is UNKNOWN"
    else
        T72I_PARSE=$(python3 -c "
import re, sys
line = sys.argv[1]
f = re.findall(r'\[[^\]]*\]|\"(?:\\\\.|[^\"\\\\])*\"|\S+', line)
want = sys.argv[2]
same = lambda i: 'yes' if len(f) >= i and f[i-1] == want else 'no'
print(len(f), same(1), same(2))
" "$T72I_REC" "$T72I_WANT" 2>/dev/null || echo "UNREADABLE")
        read -r T72I_N T72I_E1 T72I_E2 <<< "$T72I_PARSE"
        if [[ "$T72I_PARSE" == "UNREADABLE" ]]; then
            apparatus "T72i: the record parser failed; the product verdict is UNKNOWN"
        elif [[ "$T72I_N" == "25" && "$T72I_E1" == "yes" && "$T72I_E2" == "yes" ]]; then
            pass "T72i: a quote in the bucket segment is written percent-encoded, field 1 (bucket_owner) and field 2 (bucket) are both ${T72I_WANT}, in a 25-field record (create_access_log_entry, parse_s3_uri_for_host, src/logging.rs)"
        else
            fail "T72i: NOT PERCENT-ENCODED or BROKEN: a quote in the bucket segment gives ${T72I_N} fields, field1 is ${T72I_WANT}: ${T72I_E1}, field2 is ${T72I_WANT}: ${T72I_E2} (create_access_log_entry, src/logging.rs); record: ${T72I_REC:0:300}"
        fi
    fi
fi
# <<< GROUP T72
