# ledger_metric PROXY SECTION FIELD — one /metrics figure, or the literal UNREADABLE.
# Shared by T40f-h and T45. Normalised through metric_sentinel (a dead endpoint otherwise
# yields a two-line value that slips past the `== UNREADABLE` guards).
ledger_metric() {
    local proxy="$1" section="$2" field="$3"
    metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${proxy}")" 2>/dev/null \
        | python3 -c "
import sys, json
try:
    print(json.load(sys.stdin)['${section}']['${field}'])
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)"
}

# ledger_stream_count PROXY — buffered_serve_sliced_streams_total plus
# buffered_serve_degraded_chained_stream_total, or UNREADABLE if either is unreadable.
# Per-instance counters, so the traffic they judge must be pinned to PROXY.
ledger_stream_count() {
    local s c
    s=$(ledger_metric "$1" inflight_memory buffered_serve_sliced_streams_total)
    c=$(ledger_metric "$1" inflight_memory buffered_serve_degraded_chained_stream_total)
    if [[ "$s" =~ ^[0-9]+$ && "$c" =~ ^[0-9]+$ ]]; then echo $((s + c)); else echo UNREADABLE; fi
}

# Holders: N concurrent slow-reading range GETs of one cached object. Holder k reads
# LEN bytes at offset k*LEDGER_HOLDER_STRIDE and writes PREFIX-k.{pid,status,headers,
# bin,err,rc}; .rc appears only once that curl has exited (killed ones included).
LEDGER_HOLDER_STRIDE=4096
ledger_holders_start() {
    local prefix="$1" proxy="$2" url="$3" n="$4" len="$5" rate="$6" k off
    for k in $(seq 1 "$n"); do
        off=$((k * LEDGER_HOLDER_STRIDE))
        rm -f "${prefix}-${k}".{pid,status,headers,bin,err,rc}
        (
            curl -sS --proxy "$(dv_px "${proxy}")" --limit-rate "$rate" --max-time 300 \
                --range "${off}-$((off + len - 1))" \
                --dump-header "${prefix}-${k}.headers" --output "${prefix}-${k}.bin" \
                --write-out '%{http_code}' "$url" > "${prefix}-${k}.status" 2> "${prefix}-${k}.err" &
            echo "$!" > "${prefix}-${k}.pid"
            wait "$!"
            echo "$?" > "${prefix}-${k}.rc"
        ) &
    done
}
# ledger_holders_finished PREFIX N — how many of holders 1..N have exited.
ledger_holders_finished() {
    local prefix="$1" n="$2" k c=0
    for k in $(seq 1 "$n"); do
        if [[ -e "${prefix}-${k}.rc" ]]; then c=$((c + 1)); fi
    done
    echo "$c"
}
# ledger_holders_wait PREFIX N — wait, bounded at 330 s (curl's own --max-time is 300),
# for holders 1..N to exit.
ledger_holders_wait() {
    local prefix="$1" n="$2" start=$SECONDS
    while (( $(ledger_holders_finished "$prefix" "$n") < n )) && (( SECONDS - start < 330 )); do
        sleep 1
    done
}
# ledger_holder_kill PREFIX K — end holder K's transfer by killing its curl, so the
# proxy's body (and its reservation) is dropped on the next write.
ledger_holder_kill() {
    local pid
    pid=$(cat "${1}-${2}.pid" 2>/dev/null || true)
    if [[ "$pid" =~ ^[0-9]+$ ]]; then kill "$pid" 2>/dev/null || true; fi
}
# ledger_holders_kill_all PREFIX N — used only on a failed gate, so the attempt does not
# wait out the slow holders.
ledger_holders_kill_all() {
    local k
    for k in $(seq 1 "$2"); do ledger_holder_kill "$1" "$k"; done
}
# ledger_holder_ok PREFIX K SRC LEN — 0 iff holder K exited 0 with a 206, X-Cache: HIT,
# and exactly LEN bytes of SRC at offset K*LEDGER_HOLDER_STRIDE.
ledger_holder_ok() {
    local prefix="$1" k="$2" src="$3" len="$4" off bytes
    off=$((k * LEDGER_HOLDER_STRIDE))
    [[ "$(cat "${prefix}-${k}.rc" 2>/dev/null)" == "0" ]] || return 1
    [[ "$(cat "${prefix}-${k}.status" 2>/dev/null)" == "206" ]] || return 1
    grep -qi '^x-cache: HIT' "${prefix}-${k}.headers" 2>/dev/null || return 1
    bytes=$(wc -c < "${prefix}-${k}.bin" 2>/dev/null || echo 0)
    [[ "$bytes" -eq "$len" ]] 2>/dev/null || return 1
    dd if="$src" bs=1M iflag=skip_bytes,count_bytes skip="$off" count="$len" 2>/dev/null \
        | cmp -s - "${prefix}-${k}.bin"
}
# ledger_holders_summary PREFIX N — "k:rc/http/x-cache" per holder, for failure text.
ledger_holders_summary() {
    local prefix="$1" n="$2" k out="" rc st xc
    for k in $(seq 1 "$n"); do
        rc=$(cat "${prefix}-${k}.rc" 2>/dev/null || true)
        st=$(cat "${prefix}-${k}.status" 2>/dev/null || true)
        xc=$(grep -im1 '^x-cache:' "${prefix}-${k}.headers" 2>/dev/null | cut -d: -f2- | tr -d ' \r\n' || true)
        out+="${k}:${rc:-running}/${st:--}/${xc:-<absent>} "
    done
    echo "${out% }"
}
# ledger_holders_cleanup PREFIX N
ledger_holders_cleanup() {
    local k
    for k in $(seq 1 "$2"); do rm -f "${1}-${k}".{pid,status,headers,bin,err,rc}; done
}
# ledger_poll_reserved PROXY LO HI PREFIX N POLLS — poll inflight_memory.reserved_bytes
# every 0.5 s until LO <= reading <= HI (a POSITIVE condition), until any of holders
# 1..N has exited, or POLLS polls. Sets LEDGER_POLL_END (reached | holder_finished |
# exhausted), LEDGER_POLL_VALUE (last numeric reading, or UNREADABLE), LEDGER_POLL_MAX,
# LEDGER_POLL_N (numeric samples) and LEDGER_POLL_UNREADABLE. Returns 0 only on reached.
ledger_poll_reserved() {
    local proxy="$1" lo="$2" hi="$3" prefix="$4" n="$5" polls="$6" s
    LEDGER_POLL_END=exhausted
    LEDGER_POLL_VALUE=UNREADABLE
    LEDGER_POLL_MAX=0
    LEDGER_POLL_N=0
    LEDGER_POLL_UNREADABLE=0
    for _ in $(seq 1 "$polls"); do
        s=$(ledger_metric "$proxy" inflight_memory reserved_bytes)
        if [[ "$s" =~ ^[0-9]+$ ]]; then
            LEDGER_POLL_N=$((LEDGER_POLL_N + 1))
            LEDGER_POLL_VALUE="$s"
            if (( s > LEDGER_POLL_MAX )); then LEDGER_POLL_MAX="$s"; fi
            if (( s >= lo && s <= hi )); then
                LEDGER_POLL_END=reached
                return 0
            fi
        else
            LEDGER_POLL_UNREADABLE=$((LEDGER_POLL_UNREADABLE + 1))
        fi
        if (( $(ledger_holders_finished "$prefix" "$n") > 0 )); then
            LEDGER_POLL_END=holder_finished
            return 1
        fi
        sleep 0.5
    done
    return 1
}
