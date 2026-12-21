#!/usr/bin/env bash
# Relay benchmarks. Usage: loadtest/run.sh [enqueue|scaling|overhead|all] [label]
#
#   enqueue  Scenario 1: raise the POST /v1/jobs rate step by step until p99
#            latency goes above 50ms. Workers are stopped so the API is
#            measured on its own.
#   scaling  Scenario 2: preload jobs, then measure how fast 1, 2, 4 and 8
#            workers drain them (mock LLM at a fixed 100ms, no failures,
#            no rate limit), i.e. maximum end-to-end jobs per second.
#   overhead Scenario 3: one worker running 32 jobs at once against a mock
#            that answers instantly. With no LLM wait to hide behind, jobs/s
#            measures Relay's own cost per job (Redis + Postgres round
#            trips, CPU). This is the scenario to profile and optimise.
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

# worker_cpu_seconds: total CPU time the (single) worker container has used
# since it started, read from Docker's stats API.
DOCKER_SOCK=$(docker context inspect --format '{{.Endpoints.docker.Host}}' | sed 's|^unix://||')
worker_cpu_seconds() {
  local id
  id=$($COMPOSE ps -q worker | head -1)
  curl -s --unix-socket "$DOCKER_SOCK" "http://localhost/containers/$id/stats?stream=false&one-shot=true" |
    python3 -c 'import sys, json; print(round(json.load(sys.stdin)["cpu_stats"]["cpu_usage"]["total_usage"] / 1e9, 2))'
}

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
    [ "${SKIP_BUILD:-0}" = 1 ] && echo "images: pre-built, NOT from this commit (worker image $(docker images -q relay-worker:latest))"
    env | grep -E '^(MOCK_|RELAY_)' | sort
  } > "$OUT/settings.txt"
}

enqueue() {
  echo "== Scenario 1: enqueue throughput (workers stopped)"
  $COMPOSE up -d --wait postgres redis mockllm api scheduler >/dev/null 2>&1
  $COMPOSE stop worker >/dev/null 2>&1
  reset_state
  for rate in 500 1000 2000 3000 4000 5000 6000 8000 10000 12000 15000; do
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

# drain <workers> <jobs> <results file>: preload jobs with no worker running,
# start the workers, and measure how fast they finish them all.
drain() {
  local n=$1 count=$2 file=$3
  $COMPOSE rm -sf worker >/dev/null 2>&1 # fresh containers, so CPU counters start at 0
  reset_state
  k6 preload.js COUNT="$count" >/dev/null
  # TRUNCATE leaves Postgres believing the table is empty, and it may plan
  # queries for an empty table until autovacuum happens to ANALYZE it,
  # which made some runs 2x slower at random. Analyze explicitly so every
  # run starts from the same, accurate statistics.
  psql_ -c "ANALYZE jobs"
  $COMPOSE up -d --scale worker="$n" --wait worker >/dev/null 2>&1
  until [ "$(psql_ -c "SELECT count(*) FROM jobs WHERE state = 'succeeded'")" = "$count" ]; do sleep 1; done
  # Throughput is measured from the jobs themselves: from the first job
  # starting to the last finishing. Worker start-up time is excluded.
  psql_ -c "SELECT $n AS workers, count(*) AS jobs,
              round(extract(epoch FROM max(finished_at) - min(started_at))::numeric, 2) AS seconds,
              round(count(*) / extract(epoch FROM max(finished_at) - min(started_at))::numeric, 1) AS jobs_per_sec
            FROM jobs" -F ' ' | awk -v c="${RELAY_WORKER_CONCURRENCY:-4}" -v cpu="$( [ "$n" = 1 ] && worker_cpu_seconds || echo n/a )" \
    '{printf "workers=%s concurrency=%s jobs=%s seconds=%s jobs_per_sec=%s worker_cpu_seconds=%s\n",$1,c,$2,$3,$4,cpu}' | tee -a "$OUT/$file"
}

scaling() {
  local count=${SCALING_JOBS:-4000}
  echo "== Scenario 2: worker scaling ($count jobs, mock latency $MOCK_LATENCY)"
  $COMPOSE up -d --wait postgres redis mockllm api scheduler >/dev/null 2>&1
  for n in 1 2 4 8; do
    drain "$n" "$count" scaling.txt
  done
}

overhead() {
  local count=${OVERHEAD_JOBS:-10000}
  echo "== Scenario 3: per-job overhead (1 worker x 32 concurrent, instant mock, $count jobs)"
  export MOCK_LATENCY=0s RELAY_WORKER_CONCURRENCY=32
  # settings.txt was written before this override, so record it there too.
  echo "overhead scenario overrides: MOCK_LATENCY=0s RELAY_WORKER_CONCURRENCY=32" >> "$OUT/settings.txt"
  $COMPOSE up -d --wait postgres redis mockllm api scheduler >/dev/null 2>&1
  for i in 1 2 3 4 5; do # five runs, to see how much results vary
    drain 1 "$count" overhead.txt
  done
}

# Always rebuild first: `docker compose up` reuses existing images, so
# without this a benchmark could silently measure old code. SKIP_BUILD=1
# is only for deliberately measuring an older, pre-built image (A/B tests);
# settings.txt then records that the images do NOT match the commit.
if [ "${SKIP_BUILD:-0}" = 1 ]; then
  echo "SKIP_BUILD=1: using existing images, NOT rebuilt from this commit"
else
  echo "building images from the current source..."
  $COMPOSE build api worker scheduler mockllm >/dev/null
fi

record_settings
case "$MODE" in
  enqueue) enqueue ;;
  scaling) scaling ;;
  overhead) overhead ;;
  all) enqueue; scaling; overhead ;;
  *) echo "usage: $0 [enqueue|scaling|overhead|all] [label]"; exit 1 ;;
esac
echo "Raw results: $OUT"
echo "Restore the normal stack with: make up"
