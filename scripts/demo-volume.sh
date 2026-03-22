#!/usr/bin/env bash
set -euo pipefail

# ---------------------------------------------------------------------------
# StormFlow Volume Demo
# Starts the server, hammers it with jobs, inspects, cancels, and reports.
# ---------------------------------------------------------------------------

BASE="http://127.0.0.1:8080"
API="$BASE/api/v1"
BINARY="$(dirname "$0")/../stormflow/target/debug/stormflow"
declare -a JOB_IDS=()

# -- colours ----------------------------------------------------------------
RED='\033[0;31m'
GREEN='\033[0;32m'
CYAN='\033[0;36m'
YELLOW='\033[1;33m'
BOLD='\033[1m'
DIM='\033[2m'
RESET='\033[0m'

banner()  { printf "\n${BOLD}${CYAN}=== %s ===${RESET}\n\n" "$1"; }
info()    { printf "${GREEN}[+]${RESET} %s\n" "$1"; }
warn()    { printf "${YELLOW}[~]${RESET} %s\n" "$1"; }
err()     { printf "${RED}[-]${RESET} %s\n" "$1"; }
dim()     { printf "${DIM}    %s${RESET}\n" "$1"; }

cleanup() {
    if [[ -n "${SERVER_PID:-}" ]]; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
        info "Server stopped (pid $SERVER_PID)"
    fi
}
trap cleanup EXIT

# -- helpers ----------------------------------------------------------------

submit_job() {
    local name="$1" query="$2"
    local resp
    resp=$(curl -s -X POST "$API/submit" \
        -H 'Content-Type: application/json' \
        -d "{\"name\": \"$name\", \"query\": \"$query\"}")
    local id
    id=$(echo "$resp" | python3 -c "import sys,json; print(json.load(sys.stdin)['job_id'])" 2>/dev/null || echo "")
    if [[ -n "$id" ]]; then
        JOB_IDS+=("$id")
        info "Submitted  ${BOLD}$name${RESET}  ->  $id"
    else
        err "Failed to submit $name: $resp"
    fi
}

inspect_job() {
    local id="$1"
    local resp
    resp=$(curl -s "$API/jobs/$id")
    local name status query
    name=$(echo "$resp" | python3 -c "import sys,json; print(json.load(sys.stdin).get('name','?'))" 2>/dev/null)
    status=$(echo "$resp" | python3 -c "import sys,json; print(json.load(sys.stdin).get('status','?'))" 2>/dev/null)
    query=$(echo "$resp" | python3 -c "import sys,json; print(json.load(sys.stdin).get('query','?')[:60])" 2>/dev/null)
    printf "    %-14s  %-12s  %-12s  %s\n" "${id:0:14}..." "$name" "$status" "$query"
}

cancel_job() {
    local id="$1"
    local resp
    resp=$(curl -s -X DELETE "$API/jobs/$id")
    local status
    status=$(echo "$resp" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('status', d.get('error','?')))" 2>/dev/null)
    if [[ "$status" == "cancelled" ]]; then
        info "Cancelled  ${id:0:14}..."
    else
        warn "Cancel response for ${id:0:14}...: $status"
    fi
}

list_jobs() {
    local resp
    resp=$(curl -s "$API/jobs")
    echo "$resp" | python3 -c "
import sys, json
data = json.load(sys.stdin)
jobs = data.get('jobs', [])
if not jobs:
    print('    (no jobs)')
else:
    print(f'    {\"ID\":<38}  {\"NAME\":.<20}  {\"STATUS\":.<12}')
    print(f'    {\"─\"*38}  {\"─\"*20}  {\"─\"*12}')
    for j in jobs:
        print(f'    {j[\"id\"]:<38}  {j[\"name\"]:<20}  {j[\"status\"]:<12}')
    print(f'\n    Total: {len(jobs)} job(s)')
" 2>/dev/null
}

count_jobs() {
    curl -s "$API/jobs" | python3 -c "import sys,json; print(len(json.load(sys.stdin).get('jobs',[])))" 2>/dev/null
}

# -- sample queries ---------------------------------------------------------

QUERIES=(
    "SELECT user_id, COUNT(*) AS clicks FROM clickstream GROUP BY user_id"
    "SELECT page_url, COUNT(DISTINCT user_id) AS uniq FROM clicks GROUP BY page_url"
    "SELECT account_id, SUM(amount) AS total FROM transactions WHERE amount > 100"
    "SELECT device_id, AVG(reading) AS avg_temp FROM sensors GROUP BY device_id"
    "SELECT country, COUNT(*) AS orders FROM purchases GROUP BY country HAVING COUNT(*) > 50"
    "SELECT category, MIN(price) AS cheapest, MAX(price) AS priciest FROM products GROUP BY category"
    "SELECT user_id, name FROM users WHERE status = 'active'"
    "SELECT order_id, amount FROM orders WHERE amount BETWEEN 500 AND 5000"
    "SELECT region, SUM(revenue) AS total_rev FROM sales GROUP BY region"
    "SELECT sensor_id, MAX(temperature) AS peak FROM readings GROUP BY sensor_id"
    "SELECT ip_address, COUNT(*) AS hits FROM access_log GROUP BY ip_address HAVING COUNT(*) > 1000"
    "SELECT product_id, AVG(rating) AS avg_rating FROM reviews GROUP BY product_id"
    "SELECT user_id, COUNT(DISTINCT session_id) AS sessions FROM events GROUP BY user_id"
    "SELECT merchant, SUM(amount) AS volume FROM payments GROUP BY merchant"
    "SELECT endpoint, AVG(latency_ms) AS avg_latency FROM api_metrics GROUP BY endpoint"
    "SELECT warehouse_id, SUM(quantity) AS stock FROM inventory GROUP BY warehouse_id"
    "SELECT campaign_id, COUNT(*) AS conversions FROM marketing_events WHERE event_type = 'convert' GROUP BY campaign_id"
    "SELECT host, MAX(cpu_pct) AS peak_cpu FROM infra_metrics GROUP BY host"
    "SELECT user_id, SUM(watch_time) AS total_watch FROM video_events GROUP BY user_id"
    "SELECT route, COUNT(*) AS trips FROM ride_events GROUP BY route"
)

JOB_NAMES=(
    "clickstream-agg" "page-visitors" "high-value-txns" "sensor-avg"
    "country-orders" "price-range" "active-users" "mid-range-orders"
    "region-revenue" "peak-temps" "top-ips" "product-ratings"
    "user-sessions" "merchant-volume" "api-latency" "warehouse-stock"
    "campaign-conv" "host-cpu-peak" "watch-time" "route-trips"
)

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

banner "StormFlow Volume Demo"

# 1. Build if needed
if [[ ! -x "$BINARY" ]]; then
    info "Building stormflow-cli..."
    (cd "$(dirname "$0")/../stormflow" && cargo build -p stormflow-cli --quiet)
fi

# 2. Start server
info "Starting server..."
"$BINARY" server --http 127.0.0.1:8080 --tcp 127.0.0.1:9090 &>/dev/null &
SERVER_PID=$!
sleep 1

# Quick health check
HEALTH=$(curl -s "$API/health" 2>/dev/null || echo "")
if [[ -z "$HEALTH" ]]; then
    err "Server failed to start"
    exit 1
fi
info "Server healthy: $HEALTH"
echo ""

# 3. Bulk submit
banner "Phase 1: Submitting 20 Jobs"

for i in "${!QUERIES[@]}"; do
    submit_job "${JOB_NAMES[$i]}" "${QUERIES[$i]}"
    sleep 0.05
done

echo ""
info "Total jobs submitted: ${#JOB_IDS[@]}"

# 4. List all
banner "Phase 2: Listing All Jobs"
list_jobs

# 5. Inspect a few
banner "Phase 3: Inspecting 5 Random Jobs"
printf "    %-17s  %-12s  %-12s  %s\n" "ID" "NAME" "STATUS" "QUERY"
printf "    %s  %s  %s  %s\n" "$(printf '─%.0s' {1..17})" "$(printf '─%.0s' {1..12})" "$(printf '─%.0s' {1..12})" "$(printf '─%.0s' {1..40})"

INSPECT_INDICES=(0 4 9 14 19)
for idx in "${INSPECT_INDICES[@]}"; do
    inspect_job "${JOB_IDS[$idx]}"
done

# 6. Cancel a batch
banner "Phase 4: Cancelling 8 Jobs"

CANCEL_INDICES=(1 3 5 7 11 13 16 18)
for idx in "${CANCEL_INDICES[@]}"; do
    cancel_job "${JOB_IDS[$idx]}"
done

echo ""
info "Remaining jobs: $(count_jobs)"

# 7. Submit a second wave
banner "Phase 5: Second Wave - 5 More Jobs"

WAVE2_NAMES=("realtime-alerts" "batch-reprocess" "ml-features" "audit-trail" "cost-rollup")
WAVE2_QUERIES=(
    "SELECT alert_id, severity FROM alerts WHERE severity = 'critical'"
    "SELECT batch_id, status, COUNT(*) AS rows FROM batch_runs GROUP BY batch_id, status"
    "SELECT user_id, feature_name, feature_value FROM ml_features WHERE ts > 0"
    "SELECT actor, action, resource FROM audit_log WHERE action = 'delete'"
    "SELECT department, SUM(cost) AS total_cost FROM cloud_billing GROUP BY department"
)

for i in "${!WAVE2_NAMES[@]}"; do
    submit_job "${WAVE2_NAMES[$i]}" "${WAVE2_QUERIES[$i]}"
done

# 8. List final state
banner "Phase 6: Final Job State"
list_jobs

# 9. Cancel everything remaining
banner "Phase 7: Cleanup - Cancel All Remaining"

ALL_JOBS=$(curl -s "$API/jobs" | python3 -c "
import sys, json
for j in json.load(sys.stdin).get('jobs', []):
    print(j['id'])
" 2>/dev/null)

cancelled=0
while IFS= read -r jid; do
    [[ -z "$jid" ]] && continue
    cancel_job "$jid"
    cancelled=$((cancelled + 1))
done <<< "$ALL_JOBS"

echo ""
info "Cancelled $cancelled job(s)"

# 10. Final check
banner "Final State"
list_jobs

echo ""
info "Demo complete."
