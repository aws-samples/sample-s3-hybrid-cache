# >>> OUTCOME HELPERS (a test harness sources exactly this block; keep it
# self-contained). Five outcomes, one line each. See the header for the contract.
PASS=0
FAIL=0
XFAIL=0
NOTRUN=0
APPARATUS=0
EXPECT_FAIL="${EXPECT_FAIL:-}"
STRICT_PRECONDITIONS="${STRICT_PRECONDITIONS:-0}"
# _outcome_id MSG — the assertion id: the text before the first ':' with anything
# after a space dropped, so "T51g (epoch 1): ..." gives T51g.
_outcome_id() {
    local m="${1%%:*}"
    printf '%s' "${m%% *}"
}
# _expect_fail_lookup ID — prints the expected-cause substring and returns 0 when
# EXPECT_FAIL lists ID as ID=substring. An entry with no '=' never matches.
_expect_fail_lookup() {
    local id="$1" entry
    for entry in $EXPECT_FAIL; do
        [[ "$entry" == *=* ]] || continue
        if [[ "${entry%%=*}" == "$id" ]]; then
            printf '%s' "${entry#*=}"
            return 0
        fi
    done
    return 1
}
# _nonpass PREFIX COUNTER MSG — the shared body of fail/notrun/apparatus. An id
# listed in EXPECT_FAIL is XFAIL only when MSG contains its substring; listed with
# the substring absent, it is a FAIL that says so. Never inferred from MSG alone.
_nonpass() {
    local prefix="$1" counter="$2" msg="$3" id want
    id=$(_outcome_id "$msg")
    if want=$(_expect_fail_lookup "$id"); then
        if [[ -n "$want" && "$msg" == *"$want"* ]]; then
            echo "  XFAIL (expected): $msg"
            XFAIL=$((XFAIL + 1))
        else
            echo "  FAIL: $msg [EXPECT_FAIL lists ${id}=${want} but that expected cause did not appear; this line would otherwise be ${prefix}]"
            FAIL=$((FAIL + 1))
        fi
        return 0
    fi
    echo "  ${prefix}: $msg"
    printf -v "$counter" '%d' $(( ${!counter} + 1 ))
}
pass() {
    local id want
    id=$(_outcome_id "$1")
    if want=$(_expect_fail_lookup "$id"); then
        echo "  XPASS (expected to fail): $1 [EXPECT_FAIL lists ${id}=${want}; a red side that passes is a FAIL]"
        FAIL=$((FAIL + 1))
        return 0
    fi
    echo "  PASS: $1"
    PASS=$((PASS + 1))
}
fail() { _nonpass FAIL FAIL "$1"; }
notrun() { _nonpass NOT-RUN NOTRUN "$1"; }
apparatus() { _nonpass APPARATUS APPARATUS "$1"; }
# <<< OUTCOME HELPERS

assert_eq() {
    local desc="$1" expected="$2" actual="$3"
    if [[ "$actual" == "$expected" ]]; then pass "$desc"; else fail "$desc (expected='$expected' got='$actual')"; fi
}

assert_contains() {
    local desc="$1" needle="$2" haystack="$3"
    if echo "$haystack" | grep -q "$needle"; then pass "$desc"; else fail "$desc (expected to contain '$needle' in: $haystack)"; fi
}

# dv_err_text: stdin is the stderr of an `aws ... --debug` run; prints at most 200 characters of its error lines.
#   botocore's --debug dumps the prepared request and its CanonicalRequest over several lines, some without the leading timestamp, and those
#   carry x-amz-security-token, Authorization and signature values. So: timestamped lines go first, then only lines that read as an error are
#   kept, then any of those that still names a credential is dropped. Never `tail` a --debug log into the suite output.
dv_err_text() {
    local t
    t=$(grep -vE '^[0-9]{4}-[0-9]{2}-[0-9]{2} ' \
        | grep -iE 'error|fatal|unable|could not|timed out|timeout|refused|exception|failed|^aws: ' \
        | grep -viE 'x-amz-security-token|authorization|x-amz-signature|x-amz-credential|signature|secret|credential|session.?token|AKIA|ASIA' \
        | tail -3 | tr '\n' ' ' | cut -c1-200 || true)
    printf '%s' "${t:-(no error line recognised; the --debug log is not printed because it carries credentials)}"
}

assert_file_eq() {
    local desc="$1" f1="$2" f2="$3"
    if diff -q "$f1" "$f2" >/dev/null 2>&1; then pass "$desc"; else fail "$desc (files differ)"; fi
}

assert_empty() {
    local desc="$1" value="$2"
    if [[ -z "$value" ]]; then pass "$desc"; else fail "$desc (expected empty, got='$value')"; fi
}

assert_not_empty() {
    local desc="$1" value="$2"
    if [[ -n "$value" ]]; then pass "$desc"; else fail "$desc (expected non-empty, got empty)"; fi
}

