#!/usr/bin/env bash
# One measured run: fresh PostgreSQL and Kafka, both services from the packaged jars with fixed
# JVM flags, a discarded warm-up, the measured k6 scenario, the drain of the pipeline, and the
# export of everything needed to recompute the result.
#
# Usage: load-test/run.sh <ramping|constant|same-key> <variant> <output-dir>
# Scenario parameters come from the environment (RATE, DURATION, START_RATE, STEP_RATE, STEPS...).
# Extra service arguments for a variant: API_ARGS and RISK_ARGS.
# Requires: bash, curl, docker (compose), java 21, k6 and python 3, all on the same machine.
set -euo pipefail

SCENARIO=${1:?scenario: ramping, constant or same-key}
VARIANT=${2:?variant name, e.g. baseline}
OUT=${3:?output directory}

absolute() { (cd "$1" && (pwd -W 2>/dev/null || pwd)); }
ROOT=$(absolute "$(dirname "${BASH_SOURCE[0]}")/..")
PROJECT=${COMPOSE_PROJECT:-pg-load}
K6_BIN=${K6_BIN:-k6}
JAVA_BIN=${JAVA_BIN:-java}
JVM_FLAGS=${JVM_FLAGS:--Xms512m -Xmx512m -XX:+UseG1GC}
SAMPLING=${TRACING_SAMPLING_PROBABILITY:-0.1}
WARMUP_RATE=${WARMUP_RATE:-5}
WARMUP_DURATION=${WARMUP_DURATION:-60s}
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-420}
API_ARGS=${API_ARGS:-}
RISK_ARGS=${RISK_ARGS:-}
MERCHANT_A_KEY=sk_local_merchantA_7Xq2mV9pL4rT8sW1nB6cZ3dF5gH0jK
MERCHANT_B_KEY=sk_local_merchantB_9Rw4tY7uI2oP5aS8dF1gH3jK6lZ0xC
API_JAR="$ROOT/payment-api/target/payment-api-0.0.1-SNAPSHOT.jar"
RISK_JAR="$ROOT/risk-service/target/risk-service-0.0.1-SNAPSHOT.jar"

case "$SCENARIO" in
  ramping|constant|same-key) ;;
  *) echo "unknown scenario $SCENARIO" >&2; exit 2 ;;
esac
[ -f "$API_JAR" ] && [ -f "$RISK_JAR" ] || { echo "package the jars first: ./mvnw -DskipTests package" >&2; exit 2; }
[ -e "$OUT" ] && { echo "$OUT already exists" >&2; exit 2; }
mkdir -p "$OUT"
OUT=$(absolute "$OUT")

set -a
# shellcheck source=/dev/null
. "$ROOT/.env.example"
set +a
export MSYS_NO_PATHCONV=1
compose() { docker compose -p "$PROJECT" -f "$ROOT/compose.yaml" -f "$ROOT/load-test/compose.load.yaml" --env-file "$ROOT/.env.example" --profile observability "$@"; }
psql_at() { docker exec "$PROJECT-postgres-1" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -F, -c "$1"; }
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/run.log"; }
now_ms() { python -c 'import time; print(int(time.time() * 1000))'; }

PIDS=()
SAMPLER=""
start_memory_sampler() {
  command -v powershell.exe > /dev/null 2>&1 || return 0
  powershell.exe -NoProfile -Command '
    "time_ms,free_ram_mb,vmmem_mb,java_mb,k6_mb"
    while ($true) {
      $os = Get-CimInstance Win32_OperatingSystem
      $sum = { param($n) [math]::Round(((Get-Process -Name $n -ErrorAction SilentlyContinue | Measure-Object WorkingSet64 -Sum).Sum) / 1MB) }
      "{0},{1:F0},{2},{3},{4}" -f [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds(), ($os.FreePhysicalMemory / 1KB), (& $sum "vmmemWSL"), (& $sum "java"), (& $sum "k6")
      Start-Sleep -Seconds 5
    }' > "$OUT/memory.csv" 2>/dev/null &
  SAMPLER=$!
}
stop_services() {
  [ -n "$SAMPLER" ] && kill "$SAMPLER" 2>/dev/null || true
  SAMPLER=""
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  PIDS=()
}
trap stop_services EXIT

for port in 8080 8081; do
  if curl -s -o /dev/null "http://localhost:$port"; then
    echo "port $port is in use; stop whatever runs there before measuring" >&2
    exit 2
  fi
done

log "run $OUT: scenario=$SCENARIO variant=$VARIANT"
bash "$ROOT/load-test/environment.sh" > "$OUT/environment.txt" 2>&1 || true
{
  echo "command: load-test/run.sh $*"
  echo "scenario: $SCENARIO"
  echo "variant: $VARIANT"
  echo "git_commit: $(git -C "$ROOT" rev-parse HEAD)"
  echo "git_dirty_files: $(git -C "$ROOT" status --porcelain --untracked-files=no | wc -l | tr -d ' ')"
  echo "jvm_flags: $JVM_FLAGS"
  echo "api_args: $API_ARGS"
  echo "risk_args: $RISK_ARGS"
  echo "tracing_sampling_probability: $SAMPLING"
  echo "warmup: merchant B, ${WARMUP_RATE}/s for $WARMUP_DURATION, discarded"
  echo "drain_timeout_seconds: $DRAIN_TIMEOUT"
  for name in RATE DURATION START_RATE STEP_RATE STEPS STEP_SECONDS REQUESTS_PER_KEY DIFFERENT_BODY_EVERY \
              REQUEST_TIMEOUT PRE_ALLOCATED_VUS MAX_VUS; do
    [ -n "${!name:-}" ] && echo "k6_$name: ${!name}"
  done
  echo "k6_version: $("$K6_BIN" version 2>&1 | head -n 1)"
  echo "java_version: $("$JAVA_BIN" -version 2>&1 | head -n 1)"
  echo "jvm_command_line_flags: $("$JAVA_BIN" $JVM_FLAGS -XX:+PrintCommandLineFlags -version 2>&1 | head -n 1)"
  echo "postgres_settings: $(tr '\n' ' ' < "$ROOT/load-test/compose.load.yaml" | tr -s ' ')"
  echo "images: $(grep -E '^\s+image:' "$ROOT/compose.yaml" | awk '{print $2}' | tr '\n' ' ')"
} > "$OUT/config.txt"

log "recreating postgres and kafka"
compose rm -sfv postgres kafka > /dev/null 2>&1 || true
docker volume rm "${PROJECT}_postgres-data" > /dev/null 2>&1 || true
compose stop grafana > /dev/null 2>&1 || true
compose up -d --wait postgres kafka tempo prometheus > "$OUT/compose.log" 2>&1
docker exec "$PROJECT-postgres-1" sh -c 'pg_test_fsync -s 1 -f /var/lib/postgresql/fsync.test; rm -f /var/lib/postgresql/fsync.test' \
  > "$OUT/pg-test-fsync.txt" 2>&1 || true
log "fdatasync in the PostgreSQL container: $(grep -m1 -E "^\s+fdatasync" "$OUT/pg-test-fsync.txt" | xargs)"

start_service() {
  local name=$1 jar=$2; shift 2
  (cd "$OUT" && exec "$JAVA_BIN" $JVM_FLAGS -Xlog:gc*:file="gc-$name.log":time,uptime -jar "$jar" "$@" \
    > "$OUT/$name.log" 2>&1) &
  PIDS+=("$!")
}
export TRACING_EXPORT_ENABLED=true TRACING_SAMPLING_PROBABILITY="$SAMPLING"
# shellcheck disable=SC2086
start_service payment-api "$API_JAR" --spring.profiles.active=local $API_ARGS
# shellcheck disable=SC2086
start_service risk-service "$RISK_JAR" $RISK_ARGS
for _ in $(seq 1 120); do
  curl -sf http://localhost:8080/actuator/health > /dev/null && curl -sf http://localhost:8081/actuator/health > /dev/null && break
  sleep 1
done
curl -sf http://localhost:8080/actuator/health > /dev/null || { log "payment-api did not start"; exit 1; }
curl -sf http://localhost:8081/actuator/health > /dev/null || { log "risk-service did not start"; exit 1; }
log "services up"
start_memory_sampler

pending_work() {
  psql_at "SELECT (SELECT count(*) FROM payments WHERE status = 'PENDING') + (SELECT count(*) FROM outbox_events WHERE sent_at IS NULL)"
}
drain() {
  local started=$SECONDS
  while [ $((SECONDS - started)) -lt "$DRAIN_TIMEOUT" ]; do
    [ "$(pending_work)" = "0" ] && { echo $((SECONDS - started)); return 0; }
    sleep 1
  done
  echo "timeout"
}

log "warm-up: ${WARMUP_RATE}/s for $WARMUP_DURATION with merchant B (discarded)"
"$K6_BIN" run --quiet --no-color -e API_KEY="$MERCHANT_B_KEY" -e RUN_ID="warmup" -e RATE="$WARMUP_RATE" \
  -e DURATION="$WARMUP_DURATION" "$ROOT/load-test/scenarios/constant.js" > "$OUT/warmup-k6.log" 2>&1
log "warm-up drained in $(drain)s"

K6_COMMAND=("$K6_BIN" run --no-color -e API_KEY="$MERCHANT_A_KEY" -e RUN_ID="$(basename "$OUT")"
  --summary-export "$OUT/k6-summary.json" --out "csv=$OUT/k6-samples.csv.gz")
echo "k6_command: ${K6_COMMAND[*]} load-test/scenarios/$SCENARIO.js (plus scenario variables above)" >> "$OUT/config.txt"
export K6_CSV_TIME_FORMAT=unix_milli
sleep 5
pg_stats() {
  psql_at "SELECT 'wal', backend_type, context, writes, write_time, fsyncs, fsync_time FROM pg_stat_io WHERE object = 'wal'
           UNION ALL
           SELECT 'database', datname, '', xact_commit, xact_rollback, blks_read, blks_hit FROM pg_stat_database
           WHERE datname = current_database()" > "$1"
}
pg_stats "$OUT/pg-stats-start.csv"
log "measured run"
START_MS=$(now_ms)
set +e
"${K6_COMMAND[@]}" "$ROOT/load-test/scenarios/$SCENARIO.js" > "$OUT/k6.log" 2>&1
K6_EXIT=$?
set -e
END_MS=$(now_ms)
log "k6 finished with exit code $K6_EXIT"
pg_stats "$OUT/pg-stats-end.csv"
DRAIN=$(drain)
DRAINED_MS=$(now_ms)
log "pipeline drained after ${DRAIN}s"
{
  echo "measured_start_ms: $START_MS"
  echo "measured_end_ms: $END_MS"
  echo "drained_ms: $DRAINED_MS"
  echo "drain_seconds: $DRAIN"
  echo "k6_exit_code: $K6_EXIT"
} > "$OUT/timing.txt"

log "exporting database results"
MERCHANT_A="'11111111-1111-1111-1111-111111111111'"
psql_at "SELECT status, count(*) FROM payments WHERE merchant_id = $MERCHANT_A GROUP BY status ORDER BY status" \
  > "$OUT/db-status-counts.csv"
psql_at "SELECT count(*) AS idempotency_keys, (SELECT count(*) FROM payments WHERE merchant_id = $MERCHANT_A) AS payments,
                count(*) FILTER (WHERE response_status IS NULL) AS keys_without_response
         FROM idempotency_keys WHERE merchant_id = $MERCHANT_A" > "$OUT/db-idempotency.csv"
psql_at "SELECT outcome, count(*) FROM processed_events GROUP BY outcome ORDER BY outcome" > "$OUT/db-processed-outcomes.csv"
docker exec "$PROJECT-postgres-1" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "COPY (
    SELECT floor(extract(epoch FROM p.created_at) * 1000)::bigint AS created_ms,
           p.status,
           floor(extract(epoch FROM pg_xact_commit_timestamp(e.xmin)) * 1000)::bigint AS decided_ms,
           floor(extract(epoch FROM e.created_at) * 1000)::bigint AS decided_app_ms
    FROM payments p
    LEFT JOIN payment_events e ON e.payment_id = p.id AND e.from_status = 'PENDING'
    WHERE p.merchant_id = $MERCHANT_A
    ORDER BY p.created_at) TO STDOUT WITH CSV HEADER" | gzip > "$OUT/db-payments.csv.gz"

log "exporting Prometheus series"
mkdir -p "$OUT/prometheus"
export_series() {
  curl -sf -G http://localhost:9090/api/v1/query_range --data-urlencode "query=$2" \
    --data-urlencode "start=$(( START_MS / 1000 - 30 ))" --data-urlencode "end=$(( DRAINED_MS / 1000 + 10 ))" \
    --data-urlencode "step=5" > "$OUT/prometheus/$1.json" || log "could not export $1"
}
POST='uri="/payments",method="POST"'
export_series post_p95 "histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{$POST}[15s])))"
export_series post_rate_by_status "sum by (status) (rate(http_server_requests_seconds_count{$POST}[15s]))"
export_series hikari "sum by (__name__) ({__name__=~\"hikaricp_connections_(active|idle|pending|max)\",job=\"payment-api\"})"
export_series hikari_acquire_mean "rate(hikaricp_connections_acquire_seconds_sum{job=\"payment-api\"}[15s]) / rate(hikaricp_connections_acquire_seconds_count{job=\"payment-api\"}[15s])"
export_series outbox_pending "payments_outbox_pending"
export_series outbox_oldest_age "payments_outbox_oldest_pending_age_seconds"
export_series consumer_lag "kafka_consumer_group_lag"
export_series decision_p95 "histogram_quantile(0.95, sum by (le) (rate(payments_decision_latency_seconds_bucket[15s])))"
export_series process_cpu "process_cpu_usage"
export_series system_cpu "max(system_cpu_usage)"
export_series gc_pause_rate "sum by (job) (rate(jvm_gc_pause_seconds_sum[15s]))"
export_series tomcat_threads_busy "tomcat_threads_busy_threads"
export_series decisions_per_commit_sum "payments_decisions_per_commit_sum"
export_series decisions_per_commit_count "payments_decisions_per_commit_count"
export_series decisions_per_commit_max "payments_decisions_per_commit_max"

stop_services
sleep 2
for file in payment-api.log risk-service.log gc-payment-api.log gc-risk-service.log; do
  [ -f "$OUT/$file" ] && gzip -f "$OUT/$file"
done
log "computing summary"
python "$ROOT/load-test/analyze.py" run "$OUT" > "$OUT/summary.txt" 2>&1 || log "analysis failed, see summary.txt"
cat "$OUT/summary.txt" | tee -a "$OUT/run.log"
log "done"
