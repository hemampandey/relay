# Benchmarks

Every number below comes from a run recorded in [`loadtest/results/`](../loadtest/results/),
where the raw k6 summaries, runner output and settings for each run are
committed. The tables were generated from those files, not typed by hand.
Each table names the result directory it came from.

## Setup

| | |
|---|---|
| Machine | Apple M3 (4 performance + 4 efficiency cores), 8 GB RAM, macOS 27 |
| Docker | Docker Desktop VM with 8 CPUs and 3.8 GiB RAM |
| Load generator | k6 2.4.0, run in a container on the same Docker network as the API |
| Stack | Postgres 16, Redis 7, Relay API, workers, scheduler and mock LLM, all in Compose |

**Everything shares one laptop**, including k6 itself, which needs a lot of
CPU at high request rates. Absolute numbers are therefore a lower bound for
what the same code would do on separate servers. The useful comparisons are
the relative ones: between worker counts, and before vs. after a change,
measured on the same machine.

Common settings for all scenarios (see each run's `settings.txt`): the mock LLM
never fails (`MOCK_ERROR_RATE=0`, `MOCK_429_RATE=0`), no latency jitter, and
Relay's rate limiter set to unlimited (`RELAY_RATE_LIMITS=mock:0:0`), so the
numbers measure Relay rather than the limiter.

## How to reproduce

```bash
make loadtest                                   # all three scenarios
./loadtest/run.sh enqueue my-label               # or one scenario at a time
```

Results land in `loadtest/results/<label>/`. The runner rebuilds the images
from the current source first, empties Postgres and Redis before each
measurement, and runs `ANALYZE` after preloading jobs (see the confound
section below for why).

## Scenario 1: how fast can the API accept jobs?

k6 sends `POST /v1/jobs` at a constant arrival rate for 20 seconds per step,
increasing the rate until p99 latency goes above 50 ms or k6 has to drop
requests. Workers are stopped, so the API is measured on its own. All
latencies are in milliseconds.

| Target rate | Run 1: p50 / p95 / p99 | Run 2: p50 / p95 / p99 | Run 2 dropped |
|---|---|---|---|
| 500/s | 0.76ms / 1.68ms / **2.29ms** | 0.78ms / 1.72ms / **2.19ms** | 0 |
| 1000/s | 0.68ms / 1.04ms / **1.65ms** | 0.58ms / 0.92ms / **1.45ms** | 0 |
| 2000/s | 0.46ms / 0.85ms / **1.77ms** | 0.41ms / 0.76ms / **1.41ms** | 0 |
| 3000/s | 0.39ms / 0.78ms / **1.90ms** | 0.40ms / 0.76ms / **1.93ms** | 0 |
| 4000/s | 0.39ms / 0.77ms / **4.15ms** | 0.33ms / 0.70ms / **2.88ms** | 0 |
| 5000/s | 0.43ms / 0.84ms / **3.88ms** | 0.44ms / 0.86ms / **4.45ms** | 0 |
| 6000/s | 0.47ms / 1.16ms / **7.74ms** | 0.47ms / 1.02ms / **6.11ms** | 0 |
| 8000/s | 0.55ms / 9.96ms / **69.28ms** | 0.56ms / 3.79ms / **15.16ms** | 0 |
| 10000/s | not run (run stopped earlier) | 0.73ms / 20.38ms / **47.53ms** | 0 |
| 12000/s | not run (run stopped earlier) | 11.41ms / 180.41ms / **301.94ms** | 1676 |

Run 1: `loadtest/results/baseline/` (commit `80b26ce`). Run 2:
`loadtest/results/after/` (commit `171fe6b`). The API code is identical in both
runs; only the worker changed in between.

**Result:** the API keeps p99 under 10 ms up to about 6,000 requests/s. The
point where p99 crosses 50 ms moved between runs, from between 6,000 and
8,000 req/s (run 1) to between 10,000 and 12,000 req/s (run 2), with the same
code. That spread is noise from sharing the machine with k6 and the rest of
the stack, so the honest claim is "**at least ~6,000 jobs/s accepted with p99
under 10 ms on a laptop**".

**Where the time goes** (CPU profile of the API at 7,000 req/s): the Postgres
`INSERT` is 19.5% of the API's CPU, the Redis `XADD` 16.9%, and the
"job submitted" log line 7.9%; the rest is HTTP handling and JSON. Each
request needs exactly one Postgres and one Redis round trip, and both are
required for correctness, so no wasteful work was found here.

## Scenario 2: end-to-end throughput as workers scale

4,000 jobs are preloaded with no worker running, then N workers drain them.
Each worker runs 4 jobs at once, and the mock LLM takes a fixed 100 ms, so one
worker can do at most 4 / 0.1 s = **40 jobs/s**. Throughput is measured from
the jobs' own timestamps (first start to last finish), so worker start-up time
is excluded.

| Workers | Theoretical max | Before the fix: jobs/s | Speed-up | After the fix: jobs/s | Speed-up |
|---|---|---|---|---|---|
| 1 | 40 | 37.4 | 1.00x | 37.1 | 1.00x |
| 2 | 80 | 72.9 | 1.95x | 73.7 | 1.99x |
| 4 | 160 | 145.3 | 3.89x | 146.6 | 3.95x |
| 8 | 320 | 288.8 | 7.72x | 277.9 | 7.49x |

Before: `loadtest/results/baseline/`. After the HTTP pool fix (Scenario 3):
`loadtest/results/after-fix/` (commit `1c1b958`).

**Result:** scaling is close to linear: 8 workers are 7.7x faster than one
before the fix and 7.5x after it, and each worker reaches about 92% of its
theoretical 40 jobs/s. The fix makes no visible difference here, as expected:
this scenario is limited by the 100 ms LLM wait. The missing
8% is Relay's own per-job work (Redis and Postgres round trips), which this
scenario hides behind the 100 ms LLM wait. Scenario 3 removes that wait.

## Scenario 3: Relay's own cost per job, and the bottleneck that was fixed

One worker runs 32 jobs at once against a mock LLM that answers instantly, so
there is no LLM wait to hide behind: jobs/s now measures how much work Relay
itself does per job. 10,000 jobs per run, 5 runs.

### Finding the bottleneck

A CPU profile (`go tool pprof`) of the worker in this scenario showed **about
46% of its CPU inside `net/http.(*Transport).dial`**: opening new TCP
connections to the LLM provider.

The cause was the HTTP client: `&http.Client{}` uses Go's default transport,
which keeps only **2 idle connections per host**
(`http.DefaultMaxIdleConnsPerHost`). With 32 calls in flight, 30 connections
were closed after every call and re-opened for the next one. Against a real
HTTPS provider each re-dial is also a TLS handshake, adding round trips and
CPU to every call.

**The fix** (`provider.NewHTTPClient`): keep as many idle connections per
host as the worker runs calls at once. The unit test
`TestHTTPClientReusesConnections` counts TCP connections opened by a test
server for 640 requests, 32 at a time:

| Client | TCP connections opened |
|---|---|
| Default `http.Client{}` | 555 |
| `provider.NewHTTPClient(32)` | 31 |

### Before and after

Five runs each, same runner, statistics analyzed before every run.
Before: worker image built from commit `80b26ce`
(`loadtest/results/pool-before/`). After: commit `1c1b958`
(`loadtest/results/after-fix/`). "Worker CPU-s" is the CPU time the worker
container used to finish 10,000 jobs, read from Docker's stats.

| Run | Before: jobs/s | Before: worker CPU-s | After: jobs/s | After: worker CPU-s |
|---|---|---|---|---|
| 1 | 7391.1 | 2.13 | 7057.5 | 2.04 |
| 2 | 7423.2 | 2.19 | 7836.7 | 1.83 |
| 3 | 7287.4 | 2.17 | 7384.1 | 1.95 |
| 4 | 7625.3 | 2.08 | 7906.2 | 1.83 |
| 5 | 7463.8 | 2.12 | 6610.0 | 1.9 |
| **mean** | **7438** | **2.14** | **7359** | **1.91** |

**Result, honestly stated:**

- **Worker CPU per job fell 11%** (2.14 → 1.91 CPU-seconds per
  10,000 jobs), consistently across runs.
- **Throughput did not measurably change.** The means (7,438 vs 7,359 jobs/s) are
  well inside each other's range (7,287–7,625 before, 6,610–7,906 after).
  An earlier 3-round A/B experiment had suggested +6.6%; the larger 5-run
  comparison doesn't support it, so that claim was dropped.
- **The profile overstated the saving.** About 46% of the worker's sampled CPU
  was attributed to stacks under `dial`, yet removing the dials saved
  11% of measured CPU. The end-to-end measurement is the number to quote.

Throughput is flat because this scenario is limited mostly by *waiting*: each
job makes about five sequential network round trips (read, claim, call,
save, acknowledge), and saving CPU doesn't shorten waits. The fix's value is
less CPU per job, 18x fewer connections, and, against a real HTTPS provider,
far fewer TLS handshakes.

## Chaos test: 100,000 jobs while workers are killed

[`chaos/run.sh`](../chaos/run.sh) submits 100,000 jobs to 5 workers and, every
10 seconds, kills a random worker with `docker kill` (SIGKILL: no graceful
shutdown, no cleanup) and starts a fresh replacement. When every job is final,
[`chaos/checker`](../chaos/checker/main.go) checks Postgres, Redis and the mock
LLM's log of every request it received. Raw output:
[`chaos/results/run-100k/`](../chaos/results/run-100k/) (commit `b0b2e1a`).

Settings: mock LLM 100 ms ± 30 ms per call, **5% HTTP 500s and 2% HTTP 429s**;
8 concurrent jobs per worker; visibility timeout 30 s (instead of the default
2 minutes, so killed workers' jobs are reclaimed within the run).

| Check | Result |
|---|---|
| Jobs submitted / stored in Postgres | 100,000 / 100,000 |
| Final states | 100,000 succeeded |
| Workers killed during the run | 26 over 293 s |
| **Jobs lost** (missing, or stuck before a final state) | **0** |
| Succeeded jobs without a result | 0 |
| Results not backed by a successful provider call for that attempt | 0 |
| Left in Redis (waiting / in flight / delayed) | 0 / 0 / 0 |
| Provider calls | 107,644: 100,006 ok, 5,328 errors, 2,134 rate-limited, 176 cut off by a kill |
| **Jobs executed more than once** | **182 of 100,000 (0.182%)** |
| Throughput while being killed | 341 jobs/s (100,000 jobs in 293 s) |

**Verdict: PASSED.** No job was lost, and each
succeeded job's stored result came from a provider call that really succeeded
for the attempt Postgres recorded.

**Duplicate executions, explained.** Delivery is at-least-once, so a crash can
make the provider do a job's work twice. Here that happened to
182 jobs: 176 were in the middle of a
provider call when their worker was killed, and 6 had
received a successful answer but were killed before saving it. All of them were
reclaimed and run again, and in every case only one result was recorded:
conditional updates (`WHERE attempt = $n`) make a stale attempt's result
impossible to save. The cost is the extra provider calls, about
0.18% of jobs in this run; the guarantee is no lost
work and no double-recorded results.

## A benchmark flaw found along the way: stale Postgres statistics

The first "after" run reported **3,400 jobs/s**, apparently half the
baseline. Instead of trusting it, a 2x2 experiment ran both worker versions
with and without `ANALYZE` after preloading
(`loadtest/results/stale-stats-confound/ab-experiment.txt`):

| Round | Before, stale stats | Before, analyzed | After, stale stats | After, analyzed |
|---|---|---|---|---|
| 1 | 3273 | 7491 | 7972 | 8015 |
| 2 | 7411 | 7416 | 7563 | 7828 |
| 3 | 7438 | 7404 | 7912 | 7950 |

The slow mode (~3,300 jobs/s) appeared only with stale statistics, and with
either worker. The cause: the runner empties the table with `TRUNCATE`, after
which Postgres's planner believes the table is empty until autovacuum
re-analyzes it, at an unpredictable moment. Queries planned in that window are
slow. The runner now runs `ANALYZE jobs` after every preload, and the flawed
runs are kept, with an explanation, in `loadtest/results/stale-stats-confound/`.

**Lesson:** a surprising benchmark result is a reason to investigate the
benchmark before believing the result.

## Limitations

- One machine for everything (see Setup). Expect higher absolute numbers on
  separate servers.
- 20-second steps and 10,000-job drains are short; longer runs would smooth
  out noise further.
- The mock LLM answers instantly or after a fixed delay; real providers have
  long, variable latency, which makes worker concurrency (not Relay's
  overhead) the dominant factor.
