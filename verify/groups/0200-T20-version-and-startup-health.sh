# DV_GROUP=T20 DV_ORDER=0200 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T20
DV_ORDER=0200
DV_LINES=3
# ── T20: Version and startup health ──────────────────────────────────────────
echo ""
echo "T20: Health endpoint returns Healthy"
echo "  GROUP_START_EPOCH T20 $(date +%s)"
T20_STATUS=$(curl -sf --connect-timeout 5 --max-time 10 $(dv_health_url "${DV_ENDPOINT_HOST}") 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin)['status'])" 2>/dev/null || echo "unreachable")
# Health endpoint is on the proxy, not routed via S3 DNS — check via the proxy IPs directly
T20_1=$(curl -sf --connect-timeout 5 --max-time 10 $(dv_health_url "${DV_P1}") 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin)['status'])" 2>/dev/null || echo "FAIL")
T20_2=$(curl -sf --connect-timeout 5 --max-time 10 $(dv_health_url "${DV_P2}") 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin)['status'])" 2>/dev/null || echo "FAIL")
T20_3=$(curl -sf --connect-timeout 5 --max-time 10 $(dv_health_url "${DV_P3}") 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin)['status'])" 2>/dev/null || echo "FAIL")
assert_eq "T20a: proxy ${DV_P1} healthy" "Healthy" "$T20_1"
# T20b and T20c name the second and third proxy of proxy.hosts; with fewer listed they would re-read P1.
T20_NEED2="$(dv_need_proxies 2 "$DV_P1" "$DV_P2")"; T20_NEED3="$(dv_need_proxies 3 "$DV_P1" "$DV_P2" "$DV_P3")"
if [[ -n "$T20_NEED2" ]]; then notrun "T20b: ${T20_NEED2}"; else assert_eq "T20b: proxy ${DV_P2} healthy" "Healthy" "$T20_2"; fi
if [[ -n "$T20_NEED3" ]]; then notrun "T20c: ${T20_NEED3}"; else assert_eq "T20c: proxy ${DV_P3} healthy" "Healthy" "$T20_3"; fi

