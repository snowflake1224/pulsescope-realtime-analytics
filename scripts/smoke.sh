#!/usr/bin/env bash
# Wait for PulseScope health, post an event, then query the funnel.
# Usage: ./scripts/smoke.sh
# Env: INGEST_URL, QUERY_URL, API_KEY (defaults match docker-compose ports)
set -euo pipefail

INGEST_URL="${INGEST_URL:-http://127.0.0.1:28082}"
QUERY_URL="${QUERY_URL:-http://127.0.0.1:28083}"
API_KEY="${API_KEY:-dev_analytics_key}"
AUTH="Authorization: Bearer ${API_KEY}"
CT="Content-Type: application/json"

wait_ready() {
  local url="$1"
  echo "Waiting for ${url} ..."
  for i in $(seq 1 60); do
    if curl -sf "${url}" >/dev/null; then
      return 0
    fi
    sleep 2
  done
  echo "not ready: ${url}" >&2
  exit 1
}

wait_ready "${INGEST_URL}/health/ready"
wait_ready "${QUERY_URL}/health/ready"

EVENT_ID="smoke-$(date +%s)-$$"
TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
BODY="{\"event_id\":\"${EVENT_ID}\",\"event\":\"signup\",\"user_id\":\"smoke-user\",\"timestamp\":\"${TS}\",\"properties\":{\"source\":\"smoke\"}}"

echo "Posting event ${EVENT_ID} ..."
RESP=$(curl -sf -X POST "${INGEST_URL}/v1/events" -H "${AUTH}" -H "${CT}" -d "${BODY}")
echo "${RESP}" | grep -Eq '"accepted"[[:space:]]*:[[:space:]]*1' || {
  echo "ingest did not accept event: ${RESP}" >&2
  exit 1
}

# Give the processor a moment to land the event in ClickHouse.
sleep 3

echo "Querying funnel ..."
FUNNEL=$(curl -sf "${QUERY_URL}/v1/funnels?steps=signup,activation,payment" -H "${AUTH}")
echo "${FUNNEL}" | grep -q 'signup' || {
  echo "funnel response missing signup step: ${FUNNEL}" >&2
  exit 1
}

echo "SMOKE_OK event_id=${EVENT_ID} funnel_ok=1"
