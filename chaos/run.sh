#!/usr/bin/env bash
# Chaos test. Usage: chaos/run.sh [jobs] [label]
#
#   1. Starts the stack with 5 workers and a misbehaving mock LLM
#      (5% HTTP 500s, 2% HTTP 429s, 100ms +/- 30ms per call).
#   2. Submits `jobs` jobs (default 100,000).
#   3. Every 10 seconds, SIGKILLs a random worker (no chance to clean up)
#      and starts a fresh replacement.
#   4. When every job is final, runs chaos/checker to verify nothing was
#      lost and to measure duplicate executions.
#
# Results go to chaos/results/<label>/. Grafana (http://localhost:3000)
# shows the run live.
set -euo pipefail
cd "$(dirname "$0")/.."

JOBS=${1:-100000}
LABEL=${2:-$(date +%Y%m%d-%H%M%S)}
WORKERS=${WORKERS:-5}
KILL_EVERY=${KILL_EVERY:-10}
MAX_SECONDS=${MAX_SECONDS:-3600} # give up (and fail) after an hour
OUT=chaos/results/$LABEL
mkdir -p "$OUT"
COMPOSE="docker compose -f deploy/docker-compose.yml"

# The failure mix from the spec, plus settings chosen for a timely run:
#  - visibility timeout 30s (default 2m), so a killed worker's jobs are
#    reclaimed within the run rather than minutes after it;
#  - concurrency 8 per worker, so 100k jobs take minutes, not half an hour;
#  - a rate limit above what 5 workers can reach, so the adaptive limiter
#    reacts to the mock's 429s without throttling the run on its own.
export MOCK_LATENCY=100ms MOCK_LATENCY_JITTER=30ms MOCK_ERROR_RATE=0.05 MOCK_429_RATE=0.02 \
  MOCK_TIMEOUT_RATE=0 MOCK_RPM=0 MOCK_RECORD=true
export RELAY_RATE_LIMITS=mock:60000:0 RELAY_WORKER_CONCURRENCY=8 RELAY_VISIBILITY_TIMEOUT=30s \
  RELAY_LOG_LEVEL=warn

psql_() { $COMPOSE exec -T postgres psql -U relay -d relay -tAq "$@"; }
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/run.log"; }

log "building images and starting the stack"
$COMPOSE build api worker scheduler mockllm >/dev/null
$COMPOSE up -d --wait postgres redis >/dev/null 2>&1
$COMPOSE run --rm migrate up >/dev/null 2>&1 || true
$COMPOSE rm -sf worker >/dev/null 2>&1
# --force-recreate gives a fresh mock, so its request log covers only this run.
$COMPOSE up -d --force-recreate --wait mockllm api scheduler >/dev/null 2>&1
$COMPOSE up -d --wait prometheus grafana >/dev/null 2>&1
psql_ -c "TRUNCATE jobs"
$COMPOSE exec -T redis redis-cli FLUSHALL >/dev/null
$COMPOSE up -d --wait --scale worker="$WORKERS" worker >/dev/null 2>&1

{
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "git commit: $(git rev-parse --short HEAD)$(git diff --quiet || echo ' (uncommitted changes)')"
  echo "jobs: $JOBS, workers: $WORKERS, kill every: ${KILL_EVERY}s"
  echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m)"
  env | grep -E '^(MOCK_|RELAY_)' | sort
} > "$OUT/settings.txt"

log "submitting $JOBS jobs"
docker run --rm --network relay_default -v "$PWD/loadtest:/scripts:ro" -e COUNT="$JOBS" \
  grafana/k6:2.4.0 run --quiet /scripts/preload.js > "$OUT/submit.txt" 2>&1 &
SUBMITTER=$!

start=$(date +%s)
kills=0
while true; do
  sleep "$KILL_EVERY"
  elapsed=$(( $(date +%s) - start ))

  # Kill a random worker with SIGKILL: no graceful shutdown, no cleanup.
  workers=()
  while IFS= read -r name; do workers+=("$name"); done < <(
    docker ps --filter label=com.docker.compose.project=relay \
      --filter label=com.docker.compose.service=worker --format '{{.Names}}')
  if [ "${#workers[@]}" -gt 0 ]; then
    victim=${workers[RANDOM % ${#workers[@]}]}
    docker kill "$victim" >/dev/null 2>&1 || true
    docker rm "$victim" >/dev/null 2>&1 || true
    kills=$((kills + 1))
    # A replacement starts with a new name, so it is a brand-new consumer.
    $COMPOSE up -d --no-recreate --scale worker="$WORKERS" worker >/dev/null 2>&1
  fi

  stored=$(psql_ -c "SELECT count(*) FROM jobs")
  open=$(psql_ -c "SELECT count(*) FROM jobs WHERE state NOT IN ('succeeded', 'dead')")
  log "t=${elapsed}s killed ${victim:-nobody} (kill #$kills) | stored $stored/$JOBS, not final: $open"

  submitter_done=false
  kill -0 "$SUBMITTER" 2>/dev/null || submitter_done=true
  if $submitter_done && [ "$stored" -ge "$JOBS" ] && [ "$open" = 0 ]; then
    break
  fi
  if [ "$elapsed" -ge "$MAX_SECONDS" ]; then
    log "giving up after ${MAX_SECONDS}s"
    break
  fi
done
wait "$SUBMITTER" || true
duration=$(( $(date +%s) - start ))
log "all jobs final after ${duration}s and $kills worker kills; letting acknowledgements settle"
sleep 5

log "running the checker"
set +e
go run ./chaos/checker -expect "$JOBS" -out "$OUT/report.json" | tee "$OUT/report.txt"
status=${PIPESTATUS[0]}
set -e
echo "duration_seconds: $duration" >> "$OUT/settings.txt"
echo "worker_kills: $kills" >> "$OUT/settings.txt"
log "results in $OUT (checker exit code $status)"
exit "$status"
