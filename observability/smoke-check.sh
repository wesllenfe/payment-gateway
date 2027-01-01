#!/usr/bin/env bash
# Checks the observability stack against running services:
# Prometheus scrapes both services, Grafana loads the dashboard and its data sources,
# and one payment produces a trace in Tempo with spans from payment-api and risk-service.
set -euo pipefail

API_URL=${API_URL:-http://localhost:8080}
API_KEY=${API_KEY:-sk_local_merchantA_7Xq2mV9pL4rT8sW1nB6cZ3dF5gH0jK}
PROMETHEUS_URL=${PROMETHEUS_URL:-http://localhost:9090}
GRAFANA_URL=${GRAFANA_URL:-http://localhost:3000}
TEMPO_URL=${TEMPO_URL:-http://localhost:3200}

fail() { echo "FAIL: $*" >&2; exit 1; }
ok() { echo "ok:   $*"; }

wait_until() {
  local seconds=$1; shift
  for _ in $(seq 1 "$seconds"); do
    if "$@"; then return 0; fi
    sleep 1
  done
  return 1
}

target_up() {
  curl -sf -G "$PROMETHEUS_URL/api/v1/query" --data-urlencode "query=up{job=\"$1\"}" | grep -q '"1"\]'
}

for job in payment-api risk-service; do
  wait_until 30 target_up "$job" || fail "Prometheus is not scraping $job"
  ok "Prometheus scrapes $job"
done

curl -sf "$GRAFANA_URL/api/dashboards/uid/payment-gateway" | grep -q '"title":"Payment gateway"' \
  || fail "Grafana did not load the payment-gateway dashboard"
ok "Grafana loaded the dashboard"
for source in prometheus tempo; do
  curl -sf "$GRAFANA_URL/api/datasources/uid/$source/health" | grep -q '"status":"OK"' \
    || fail "Grafana data source $source is not healthy"
  ok "Grafana data source $source is healthy"
done

trace_id=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
span_id=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
payment=$(curl -sf -X POST "$API_URL/payments" \
  -H "Authorization: Bearer $API_KEY" \
  -H "Idempotency-Key: smoke-$trace_id" \
  -H "Content-Type: application/json" \
  -H "traceparent: 00-$trace_id-$span_id-01" \
  -d '{"amountInCents": 1500, "currency": "BRL"}') || fail "POST /payments failed"
payment_id=$(echo "$payment" | grep -o '"id":"[^"]*"' | head -n 1 | cut -d'"' -f4)
ok "created payment $payment_id with trace $trace_id"

decided() {
  curl -sf "$API_URL/payments/$payment_id" -H "Authorization: Bearer $API_KEY" | grep -qv '"status":"PENDING"'
}
wait_until 60 decided || fail "payment $payment_id is still PENDING after 60 s"
ok "payment decided"

trace_has_both_services() {
  local trace
  trace=$(curl -sf "$TEMPO_URL/api/v2/traces/$trace_id") || return 1
  echo "$trace" | grep -q '"stringValue":"payment-api"' && echo "$trace" | grep -q '"stringValue":"risk-service"'
}
wait_until 60 trace_has_both_services || fail "Tempo has no trace $trace_id with spans from both services"
ok "Tempo has trace $trace_id with spans from payment-api and risk-service"
