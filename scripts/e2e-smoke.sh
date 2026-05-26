#!/usr/bin/env sh
set -eu

ROOT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$ROOT_DIR"

HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:8080/healthz}"
READY_URL="${READY_URL:-http://127.0.0.1:8080/readyz}"
TOP_URL="${TOP_URL:-http://127.0.0.1:8080/v1/top-queries?limit=10}"
KAFKA_BROKERS="${KAFKA_BROKERS:-localhost:9092}"
READY_TIMEOUT_SECONDS="${READY_TIMEOUT_SECONDS:-90}"
TOP_TIMEOUT_SECONDS="${TOP_TIMEOUT_SECONDS:-30}"

QUERY="e2e-smoke-$(date +%s)"
SESSION_ID="e2e-session-$(date +%s)"

dump_debug() {
  docker compose ps -a || true
  docker compose logs --tail=200 top-queries-service || true
}

wait_http_ok() {
  url="$1"
  timeout="$2"
  label="$3"
  start="$(date +%s)"

  while :; do
    if curl -fsS --max-time 2 "$url" >/dev/null 2>&1; then
      return 0
    fi

    now="$(date +%s)"
    elapsed=$((now - start))
    if [ "$elapsed" -ge "$timeout" ]; then
      echo "timeout waiting for $label at $url" >&2
      dump_debug
      return 1
    fi

    sleep 1
  done
}

wait_top_contains_query() {
  start="$(date +%s)"

  while :; do
    body="$(curl -fsS --max-time 2 "$TOP_URL" 2>/dev/null || true)"
    if printf '%s' "$body" | grep -F "\"query\":\"$QUERY\"" >/dev/null &&
      printf '%s' "$body" | grep -F '"count":3' >/dev/null; then
      printf '%s\n' "$body"
      return 0
    fi

    now="$(date +%s)"
    elapsed=$((now - start))
    if [ "$elapsed" -ge "$TOP_TIMEOUT_SECONDS" ]; then
      echo "timeout waiting for top to contain query=$QUERY count=3" >&2
      echo "last response: $body" >&2
      dump_debug
      return 1
    fi

    sleep 1
  done
}

echo "starting docker compose stack"
docker compose up -d --build

echo "waiting for health"
wait_http_ok "$HEALTH_URL" "$READY_TIMEOUT_SECONDS" "healthz"

echo "waiting for readiness"
wait_http_ok "$READY_URL" "$READY_TIMEOUT_SECONDS" "readyz"

echo "sending smoke events query=$QUERY"
go run ./cmd/search-event-producer \
  -brokers "$KAFKA_BROKERS" \
  -query "$QUERY" \
  -session-id "$SESSION_ID" \
  -count 3

echo "waiting for top response"
wait_top_contains_query >/dev/null

echo "e2e smoke passed"
