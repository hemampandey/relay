#!/usr/bin/env bash
# Relay benchmarks. Usage: loadtest/run.sh [enqueue|scaling|all] [label]
#
#   enqueue  Scenario 1: raise the POST /v1/jobs rate step by step until p99
#            latency goes above 50ms. Workers are stopped so the API is
#            measured on its own.
#   scaling  Scenario 2: preload jobs, then measure how fast 1, 2, 4 and 8
#            workers drain them (mock LLM at a fixed 100ms, no failures,
#            no rate limit), i.e. maximum end-to-end jobs per second.
#
# Raw results go to loadtest/results/<label>/. Everything runs on this one
# machine, so treat absolute numbers as a lower bound and compare runs
# made on the same machine.
set -euo pipefail
cd "$(dirname "$0")/.."

MODE=${1:-all}
LABEL=${2:-$(date +%Y%m%d-%H%M%S)}
OUT=loadtest/results/$LABEL
mkdir -p "$OUT"

COMPOSE="docker compose -f deploy/docker-compose.yml"
K6_IMAGE=grafana/k6:2.4.0
NETWORK=relay_default

# Benchmark settings, passed to the containers through Compose.
export MOCK_LATENCY=100ms MOCK_LATENCY_JITTER=0s MOCK_ERROR_RATE=0 MOCK_429_RATE=0 MOCK_TIMEOUT_RATE=0 MOCK_RPM=0
export RELAY_RATE_LIMITS=mock:0:0 # 0 = unlimited: measure Relay, not the limiter
export RELAY_LOG_LEVEL=${RELAY_LOG_LEVEL:-info}

psql_() { $COMPOSE exec -T postgres psql -U relay -d relay -tAq "$@"; }

k6() { # k6 <script> [env...]
  local script=$1; shift
  local envs=()
  for e in "$@"; do envs+=(-e "$e"); done
  docker run --rm --network "$NETWORK" \
    -v "$PWD/loadtest:/scripts:ro" -v "$PWD/$OUT:/results" \
    "${envs[@]}" "$K6_IMAGE" run --quiet "/scripts/$script"
}

reset_state() {
  # Start each measurement from empty storage so earlier runs can't skew it.
  psql_ -c "TRUNCATE jobs"
  $COMPOSE exec -T redis redis-cli FLUSHALL >/dev/null
}

record_settings() {
  {
    echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "git commit: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (uncommitted changes)')"
    echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null || nproc) cores"
    echo "ram: $(( $(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1073741824 )) GB"
    echo "docker vm: $(docker info --format '{{.NCPU}} CPUs, {{.MemTotal}} bytes')"
    echo "k6: $K6_IMAGE"
    env | grep -E '^(MOCK_|RELAY_)' | sort
  } > "$OUT/settings.txt"
}

enqueue() {
  echo "== Scenario 1: enqueue throughput (workers stopped)"
  $COMPOSE up -d --wait postgres redis mockllm api scheduler >/dev/null 2>&1
  $COMPOSE stop worker >/dev/null 2>&1
  reset_state
  for rate in 100 200 400 600 800 1000 1200 1500 2000 2500 3000; do
    line=$(k6 enqueue.js RATE=$rate DURATION=20s OUT=/results/enqueue-$rate.json)
    echo "$line" | tee -a "$OUT/enqueue.txt"
    p99=$(echo "$line" | sed -E 's/.*p99=([0-9.]+)ms.*/\1/')
    dropped=$(echo "$line" | sed -E 's/.*dropped=([0-9]+).*/\1/')
    if awk -v p="$p99" 'BEGIN { exit !(p > 50) }' || [ "$dropped" -gt 0 ]; then
      echo "p99 above 50ms (or requests dropped) at ${rate}/s: stopping" | tee -a "$OUT/enqueue.txt"
      break
    fi
  done
}

scaling() {
  local count=${SCALING_JOBS:-4000}
  echo "== Scenario 2: worker scaling ($count jobs, mock latency $MOCK_LATENCY)"
  $COMPOSE up -d --wait postgres redis mockllm api scheduler >/dev/null 2>&1
  for n in 1 2 4 8; do
    $COMPOSE stop worker >/dev/null 2>&1
    reset_state
    k6 preload.js COUNT="$count" >/dev/null
    $COMPOSE up -d --scale worker="$n" --wait worker >/dev/null 2>&1
    until [ "$(psql_ -c "SELECT count(*) FROM jobs WHERE state = 'succeeded'")" = "$count" ]; do sleep 1; done
    # Throughput is measured from the jobs themselves: from the first job
    # starting to the last finishing. Worker start-up time is excluded.
    psql_ -c "SELECT $n AS workers, count(*) AS jobs,
                round(extract(epoch FROM max(finished_at) - min(started_at))::numeric, 2) AS seconds,
                round(count(*) / extract(epoch FROM max(finished_at) - min(started_at))::numeric, 1) AS jobs_per_sec
              FROM jobs" -F ' ' | awk '{printf "workers=%s jobs=%s seconds=%s jobs_per_sec=%s\n",$1,$2,$3,$4}' | tee -a "$OUT/scaling.txt"
  done
}

record_settings
case "$MODE" in
  enqueue) enqueue ;;
  scaling) scaling ;;
  all) enqueue; scaling ;;
  *) echo "usage: $0 [enqueue|scaling|all] [label]"; exit 1 ;;
esac
echo "Raw results: $OUT"
echo "Restore the normal stack with: make up"
