# Interview notes

Fifteen questions an interviewer is likely to ask about Relay, with answers
based on the actual code and measurements. They are a starting point: rewrite
each one in your own words, and be ready to open the file it points to.

---

### 1. Walk me through what happens when a job is submitted.

`POST /v1/jobs` ([`api.handleSubmit`](../internal/api/api.go)) checks the API
key, validates the body, and inserts a row in Postgres with state `queued`
(or `scheduled` for a future `run_at`). Then it `XADD`s **only the job ID** to
`relay:jobs:normal` or `relay:jobs:high` and returns `202 Accepted`, in a few
milliseconds.

A worker blocked on `XREADGROUP` receives the ID
([`worker.handle`](../internal/worker/worker.go)). It runs
`UPDATE ... SET state='running', attempt=attempt+1 WHERE state='queued'`. If
that matches no row, another worker already has the job and this message is
skipped. Then it waits for a rate-limit token, calls the provider with a
timeout, saves the outcome, and only then `XACK`s the message.

### 2. Why Redis Streams rather than Kafka or a Postgres table?

Streams give me blocking reads, a pending list of delivered-but-unacknowledged
messages per consumer, and `XAUTOCLAIM` to take over a dead consumer's
messages. That is crash recovery out of the box.

Kafka assigns each partition to one consumer, so a 60-second job blocks the
messages behind it, and it's heavy to run for this load. Postgres
`SKIP LOCKED` would avoid the dual write, and I'd consider it for a smaller
system. But it means polling, and building delays, priorities and reclaiming
by hand. See [design decision 1](design-decisions.md#1-redis-streams-as-the-queue-not-kafka-not-postgres-skip-locked).

### 3. What delivery guarantee does Relay give? Why not exactly-once?

At-least-once delivery, with exactly-once *recording* of results. I acknowledge
only after the outcome is saved, so any crash leaves the message pending and the
job is retried. A job can therefore run twice.

Exactly-once delivery is impossible here because the LLM call is an external
side effect: if the worker dies right after the call, nothing can know whether
the provider did the work. What I *can* guarantee is that only one result is
stored. In the chaos test, 0.18% of jobs ran twice, and every one still had
exactly one result.

### 4. A worker is killed in the middle of a job. What happens, step by step?

1. The job is `running` in Postgres, and its message is pending under that
   worker's consumer name in Redis.
2. The worker stops heartbeating, so the message's idle time grows.
3. After the visibility timeout, the scheduler's `XAUTOCLAIM` takes the message
   ([`scheduler.recover`](../internal/scheduler/scheduler.go)).
4. It reads the job from Postgres: still `running`, so it runs
   `UPDATE ... SET state='queued' WHERE state='running' AND attempt=$n`,
   adds a fresh message to the stream, and acknowledges the old one.
5. Another worker picks it up as attempt n+1.

If that was the job's last attempt, it is dead-lettered instead, so a job that
crashes every worker can't loop forever.

### 5. How do you stop a slow, stale worker from overwriting a newer result?

Fencing with the attempt number. Every outcome update includes it:
`WHERE id=$1 AND state='running' AND attempt=$2`
([`repository.go`](../internal/job/repository.go)). Suppose worker A freezes on
attempt 1, its job is reclaimed, and worker B runs attempt 2. When A wakes up
and tries to save, its update matches no row, returns `ErrStaleAttempt`, and
its result is discarded. The chaos checker verifies this end to end: every
stored result matches a successful provider call *for the attempt Postgres
recorded*.

### 6. Two identical requests with the same Idempotency-Key arrive at the same instant. How do you create only one job?

The database decides. A partial unique index on `(api_key_id, idempotency_key)`
plus `INSERT ... ON CONFLICT DO NOTHING RETURNING ...`. One insert wins; the
other waits for it to commit, inserts nothing, and then reads the winner's row
([`Repository.Create`](../internal/job/repository.go)). Doing "SELECT, then
INSERT if missing" in Go would race. The integration test fires 20 requests at
once (released together by closing a channel) and checks there's exactly one
row. A reused key with a *different* body returns 422.

### 7. The API writes to Postgres and then Redis. What if it crashes in between?

That's the dual-write problem. The job would sit `queued` with no message. I
chose a **sweeper** over an outbox table: the scheduler re-enqueues jobs that
have been `queued` for over 10 minutes, or `scheduled` and long overdue
([`scheduler.sweep`](../internal/scheduler/scheduler.go)). If the job was on a
stream all along, the duplicate message is harmless, because the second worker's
`MarkRunning` matches no row. The trade-off is up to 10 minutes of delay for a
lost job, in exchange for no extra writes on the hot path.

### 8. How do retries work, and why "full jitter"?

Errors are classified ([`retry.Classify`](../internal/retry/classify.go)):
timeouts, 5xx, 408 and 429 are retried; other 4xx are not, because they'd fail
again. The wait is random in `[0, min(5 min, 1 s × 2^(n-1))]`, or `Retry-After`
if longer. The job goes into a Redis sorted set scored by its due time, and the
scheduler moves due jobs back to the stream.

Full jitter matters because failures are correlated. If the provider blips,
thousands of jobs fail together, and fixed delays would make them retry
together and cause the next outage.

### 9. How does the rate limiter work across many workers?

Two token buckets per provider in Redis (requests/min and tokens/min), checked
and decremented by one Lua script
([`take.lua`](../internal/ratelimit/take.lua)). Lua runs atomically in Redis, so
two workers can't both take the last token. The script uses Redis's `TIME`, so
workers' clock drift doesn't matter. A call needs both buckets, all or nothing,
and a worker that can't get tokens waits instead of calling anyway. The
integration test with 10 concurrent callers got 49 calls in 3.9 s against a
theoretical maximum of 49.04.

### 10. Explain AIMD. Why the cooldown?

Additive increase, multiplicative decrease, from TCP congestion control. Each
provider has a factor that scales its limits: a 429 halves it, and each success
adds 0.01 ([`feedback.lua`](../internal/ratelimit/feedback.lua)). It backs off
hard when the provider is overloaded, then probes back up gently.

Without the cooldown, 8 workers hitting the same burst of 429s would halve the
rate 8 times, straight down to the 5% floor. With a 2-second cooldown, one
burst counts as one halving. In a demo where Relay was set to 30 req/s against a
provider that really allowed 10/s, it settled around 7–14 req/s, and all jobs
succeeded.

### 11. How did you choose the visibility timeout? What do heartbeats do?

While a job runs, the worker resets its message's idle time every 30 s with
`XCLAIM ... JUSTID` ([`worker.heartbeat`](../internal/worker/worker.go)). So a
job is only reclaimed if its worker stops heartbeating, however long the LLM
call takes. The 2-minute timeout therefore just has to survive a few missed
heartbeats (there are four per timeout), not the longest job.

The trade-off: a dead worker's jobs wait up to 2 minutes, versus wrongly
reclaiming a healthy job and paying for it twice. `TestHeartbeatKeepsLongJobAlive`
runs a job 5× longer than the timeout and checks it was called only once.

### 12. How does graceful shutdown work?

Two contexts with different lifetimes ([`worker.Run`](../internal/worker/worker.go)).
SIGTERM cancels the "stop reading" context immediately, so no new jobs are
taken. In-flight jobs run on a context built with `context.WithoutCancel`,
which is cancelled only if the 30 s deadline passes. If a job is cut off, the
worker records nothing and leaves its message unacknowledged for reclaiming.
Results are saved on yet another detached context, so a result we've already
paid for isn't thrown away because the deadline passed a moment later. Compose
gives workers 40 s before SIGKILL.

### 13. How do you know no jobs are lost?

The chaos test ([`chaos/run.sh`](../chaos/run.sh)): 100,000 jobs, a mock
provider with 5% errors and 2% 429s, and a random worker SIGKILLed every ~11 s
(26 kills). Then a checker ([`chaos/checker`](../chaos/checker/main.go))
verifies:
- all 100,000 jobs are in Postgres and final;
- each stored result matches a successful provider call for its recorded
  attempt (using the mock's request log);
- Redis has nothing waiting, in flight or delayed.

**Result: 0 lost.** 182 jobs (0.18%) ran twice, and the checker explains every
one: 176 were mid-call when their worker died, and 6 got their answer but died
before saving it.

### 14. Tell me about a performance problem you found.

pprof on a worker running 32 jobs at once showed ~46% of its CPU in
`net/http.(*Transport).dial`. Go's default transport keeps only 2 idle
connections per host, so 30 of 32 connections were closed and re-dialled on
every call (and against HTTPS, each one would be a TLS handshake). I sized the
pool to the worker's concurrency (`provider.NewHTTPClient`). A test counts
connections: 555 opened before, 31 after, for 640 requests.

Measured end to end over 5 runs each, worker CPU per job fell 11%, while
throughput didn't change beyond noise: that scenario is bound by network round
trips, not CPU. So the profile had overstated the saving, and I report the
measured 11%, not the 46%.

Three lessons came with it:
- An early 3-round comparison showed +6.6% throughput. A 5-run comparison
  didn't back it up, so I dropped the claim. Small samples mislead.
- The first "after" run looked **2× slower**. I ran a 2×2 experiment and found
  my benchmark was flawed: `TRUNCATE` left stale Postgres statistics.
- The new test was **flaky on CI**. Connections return to the pool
  asynchronously, so I reproduced the failure on 2 CPUs and fixed the bound.

### 15. What are the limitations? What would you change for production scale?

- **Single Redis and Postgres.** Next would be Redis replication with
  failover, and Postgres with a replica and connection pooling (PgBouncer).
- **Strict priority can starve `normal` jobs** under endless `high` traffic. A
  weighted read (e.g. 4 high : 1 normal) would fix that.
- **The token estimate** (prompt/4 plus a reserve) isn't reconciled with real
  usage after the call.
- **Duplicate executions** could be reduced by passing an idempotency key to
  providers that support one.
- **No user accounts:** keys come from environment variables. Real
  multi-tenancy needs stored, hashed keys and per-tenant limits.
- **The sweeper's fixed threshold** could misfire under a very long backlog. An
  outbox table would remove the dual write entirely, at the cost of an extra
  write per job.
