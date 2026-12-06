#!/usr/bin/env bash
# Runs one load-test scenario against the local Docker Compose stack and
# prints a JSON result combining k6 (ingestion) and database/receiver
# measurements (delivery).
#
#   ./scripts/loadtest.sh <scenario> [EVENTS=1000] [VUS=20] [ENDPOINTS=1]
#        [RECEIVER=http://receiver:9999/ok] [PAYLOAD_BYTES=0]
#        [CHAOS=none|redis-restart|worker-kill] [CHAOS_AFTER=5]
#        [RETRY_SCHEDULE=1,1]
#
# Prerequisites: docker compose up -d --build; docker compose --profile loadtest up -d receiver
# Requires ALLOW_INSECURE_HTTP=true and SSRF_ALLOWED_CIDRS covering the Docker
# network in .env (the receiver is a private http:// destination).
set -euo pipefail

SCENARIO="${1:?usage: loadtest.sh <scenario> [VAR=value ...]}"; shift
for kv in "$@"; do export "${kv?}"; done
EVENTS="${EVENTS:-1000}"; VUS="${VUS:-20}"; ENDPOINTS="${ENDPOINTS:-1}"
RECEIVER="${RECEIVER:-http://receiver:9999/ok}"; PAYLOAD_BYTES="${PAYLOAD_BYTES:-0}"
CHAOS="${CHAOS:-none}"; CHAOS_AFTER="${CHAOS_AFTER:-5}"; RETRY_SCHEDULE="${RETRY_SCHEDULE:-}"
K6_IMAGE="${K6_IMAGE:-grafana/k6:0.55.0}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
set -a; . ./.env; set +a
API_PORT="${API_HOST_PORT:-8080}"; WORKER_PORT="${WORKER_HOST_PORT:-9091}"; RECEIVER_PORT="${RECEIVER_HOST_PORT:-19999}"
API="http://localhost:${API_PORT}/api/v1"
RESULTS="$ROOT/tests/load/results"; mkdir -p "$RESULTS"
RUN_ID="$(date +%s)"
json() { python -c "import sys,json; print(json.load(sys.stdin)$1)"; }
psqlq() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "${POSTGRES_DB:-hookflow}" -At -F'|' -c "$1"; }
metric() { curl -s "$1" | awk -v m="$2" '$1 == m {print $2}' | head -1; }

# One load-test organization, registered once and reused (login afterwards).
CREDS="$RESULTS/.owner"
if [[ ! -f "$CREDS" ]]; then
  EMAIL="loadtest-$RUN_ID@hookflow.test"
  curl -sf -X POST "$API/auth/register" -H 'Content-Type: application/json' \
    -d "{\"organization_name\":\"Load Test\",\"email\":\"$EMAIL\",\"password\":\"load-test-password\"}" > /dev/null
  echo "$EMAIL" > "$CREDS"
fi
TOKEN=$(curl -sf -X POST "$API/auth/login" -H 'Content-Type: application/json' \
  -d "{\"email\":\"$(cat "$CREDS")\",\"password\":\"load-test-password\"}" | json "['access_token']")

SCHEDULE_JSON="[5,30,120,600,1800]"
[[ -n "$RETRY_SCHEDULE" ]] && SCHEDULE_JSON="[$RETRY_SCHEDULE]"
curl -sf -X PATCH "$API/organizations/me" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d "{\"retry_schedule_seconds\":$SCHEDULE_JSON}" > /dev/null

curl -sf -X POST "http://localhost:${RECEIVER_PORT}/reset" > /dev/null

# Background sampler: peak memory, DB pool usage and queue depth during the run.
SAMPLES="$RESULTS/$SCENARIO-$RUN_ID.samples"; : > "$SAMPLES"
(
  while true; do
    mem=$(docker stats --no-stream --format '{{.Name}}={{.MemUsage}}' hookflow-api-1 hookflow-worker-1 hookflow-postgres-1 2>/dev/null | tr '\n' ' ')
    apiconn=$(metric "http://localhost:${API_PORT}/metrics" hookflow_db_pool_acquired_connections)
    wconn=$(metric "http://localhost:${WORKER_PORT}/metrics" hookflow_db_pool_acquired_connections)
    busy=$(metric "http://localhost:${WORKER_PORT}/metrics" hookflow_delivery_workers_busy)
    due=$(curl -s "http://localhost:${WORKER_PORT}/metrics" | awk '$1 == "hookflow_queue_deliveries{state=\"due\"}" {print $2}')
    echo "$(date +%s) $mem api_conn=$apiconn worker_conn=$wconn busy=$busy due=$due" >> "$SAMPLES"
    sleep 2
  done
) & SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null || true' EXIT

if [[ "$CHAOS" != "none" ]]; then
  (
    sleep "$CHAOS_AFTER"
    case "$CHAOS" in
      redis-restart) echo "chaos: restarting redis" >&2; docker compose restart redis > /dev/null 2>&1 ;;
      worker-kill) echo "chaos: SIGKILL worker" >&2; docker compose kill -s SIGKILL worker > /dev/null 2>&1
                   sleep 3; docker compose start worker > /dev/null 2>&1 ;;
    esac
  ) &
fi

START=$(date +%s.%N)
MSYS_NO_PATHCONV=1 docker run --rm --network hookflow_default \
  -v "$(cd tests/load && pwd -W 2>/dev/null || pwd):/scripts:ro" -v "$(cd "$RESULTS" && pwd -W 2>/dev/null || pwd):/results" \
  -e API=http://api:8080/api/v1 -e OWNER_TOKEN="$TOKEN" -e SCENARIO="$SCENARIO" -e RUN_ID="$RUN_ID" \
  -e EVENTS="$EVENTS" -e VUS="$VUS" -e ENDPOINTS="$ENDPOINTS" -e RECEIVER="$RECEIVER" -e PAYLOAD_BYTES="$PAYLOAD_BYTES" \
  "$K6_IMAGE" run --quiet /scripts/ingest.js > "$RESULTS/$SCENARIO-$RUN_ID.k6.log" 2>&1 || { cat "$RESULTS/$SCENARIO-$RUN_ID.k6.log"; exit 1; }

# Wait until every delivery of this run has finished (or 15 minutes pass).
FILTER="w.name LIKE 'load-${SCENARIO}-${RUN_ID}-%'"
for _ in $(seq 1 900); do
  active=$(psqlq "SELECT count(*) FROM deliveries d JOIN webhook_endpoints w ON w.id = d.endpoint_id
                  WHERE $FILTER AND d.status IN ('pending','processing','retry_scheduled')")
  [[ "$active" == "0" ]] && break
  sleep 1
done
END=$(date +%s.%N)
kill $SAMPLER 2>/dev/null || true

DB=$(psqlq "
  SELECT count(*),
         count(*) FILTER (WHERE d.status = 'delivered'),
         count(*) FILTER (WHERE d.status = 'failed'),
         count(*) FILTER (WHERE d.status IN ('pending','processing','retry_scheduled')),
         round(extract(epoch FROM max(d.completed_at) - min(d.created_at))::numeric, 2),
         round((1000 * percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM d.completed_at - d.created_at))
                FILTER (WHERE d.status = 'delivered'))::numeric, 1),
         round((1000 * percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM d.completed_at - d.created_at))
                FILTER (WHERE d.status = 'delivered'))::numeric, 1),
         round((1000 * percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM d.completed_at - d.created_at))
                FILTER (WHERE d.status = 'delivered'))::numeric, 1),
         (SELECT count(*) FROM delivery_attempts a JOIN deliveries d2 ON d2.id = a.delivery_id
            JOIN webhook_endpoints w2 ON w2.id = d2.endpoint_id WHERE w2.name LIKE 'load-${SCENARIO}-${RUN_ID}-%')
    FROM deliveries d JOIN webhook_endpoints w ON w.id = d.endpoint_id WHERE $FILTER")
RECV=$(curl -s "http://localhost:${RECEIVER_PORT}/stats")
K6=$(cat "$RESULTS/$SCENARIO-$RUN_ID.k6.json")

python - "$DB" "$RECV" "$K6" "$SAMPLES" "$START" "$END" "$CHAOS" > "$RESULTS/$SCENARIO-$RUN_ID.json" <<'PY'
import json, re, sys
db, recv, k6, samples_path, start, end, chaos = sys.argv[1:8]
total, delivered, failed, active, span, p50, p95, p99, attempts = db.split('|')
k6, recv = json.loads(k6), json.loads(recv)
def mib(v):
    m = re.match(r'([\d.]+)(KiB|MiB|GiB|B)', v)
    if not m: return 0
    return float(m[1]) * {'B': 1/2**20, 'KiB': 1/1024, 'MiB': 1, 'GiB': 1024}[m[2]]
peak = {}
for line in open(samples_path):
    for tok in line.split()[1:]:
        if '=' not in tok: continue
        k, v = tok.split('=', 1)
        if k.startswith('hookflow-'):
            peak[k + '_mem_mib'] = max(peak.get(k + '_mem_mib', 0), round(mib(v), 1))
        elif v not in ('', 'None'):
            try: peak[k] = max(peak.get(k, 0), float(v))
            except ValueError: pass
span = float(span or 0)
out = {
    **k6,
    'chaos': chaos,
    'deliveries': {'total': int(total), 'delivered': int(delivered), 'failed': int(failed), 'unfinished': int(active),
                   'attempts': int(attempts),
                   'span_s': span, 'throughput_per_s': round(int(delivered) / span, 1) if span else None,
                   'end_to_end_ms': {'p50': float(p50 or 0), 'p95': float(p95 or 0), 'p99': float(p99 or 0)}},
    'receiver': recv,
    'peaks': peak,
    'wall_clock_s': round(float(end) - float(start), 1),
}
print(json.dumps(out, indent=2))
PY
cat "$RESULTS/$SCENARIO-$RUN_ID.json"
