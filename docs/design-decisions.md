# Design decisions

Short records of the main design choices: the context, what was decided,
what else was considered, and what it costs. Code references point to where
each decision lives.

---

## 1. Redis Streams as the queue (not Kafka, not Postgres `SKIP LOCKED`)

**Context.** Jobs must be handed to whichever worker is free, survive a worker
crashing, and support priorities, delays and retries. Throughput needs are
moderate (thousands of jobs per second at most), while each job is slow
(seconds to a minute).

**Decision.** Redis Streams with one consumer group (`workers`) and two
streams, `relay:jobs:high` and `relay:jobs:normal`
([`internal/queue/queue.go`](../internal/queue/queue.go)).

**Alternatives.**
- **Kafka** gives durable, replayable, partitioned logs at very high
  throughput. But a partition is consumed by one consumer at a time, so a slow
  job blocks everything behind it in that partition. Per-message
  acknowledgement and redelivery after a crash need extra machinery. Running
  Kafka is also far heavier than this load justifies.
- **Postgres as the queue** (`SELECT ... FOR UPDATE SKIP LOCKED`) is a strong
  option: one system, transactional, no dual write. Its costs are polling or
  `LISTEN/NOTIFY` instead of blocking reads, and row locks and dead tuples at
  high churn. Delays, priorities and crash recovery also have to be built
  from scratch with timestamps.
- **Redis Streams** offer, built in: blocking reads (`XREADGROUP BLOCK`), a
  per-consumer pending list that remembers delivered-but-unacknowledged
  messages, and `XAUTOCLAIM` to take those over from a dead consumer. That is
  exactly the crash-recovery model Relay needs.

**Consequences.** Two stores instead of one, so Relay has a dual-write problem
to handle (decision 3). Redis must persist its data (`appendonly yes`), and
acknowledged entries must be trimmed explicitly, because `XACK` doesn't delete
anything (`Queue.Trim`).

---

## 2. At-least-once delivery, not exactly-once

**Context.** A worker can crash at any moment: before calling the LLM, during
the call, after the call but before saving the result, or after saving but
before acknowledging the message.

**Decision.** At-least-once delivery with **exactly-once recording of
results**. The message is acknowledged only after the job's final state is
saved ([`worker.handle`](../internal/worker/worker.go)). Any crash before that
leaves the message pending, so it is reclaimed and the job runs again.

**Why not exactly-once?** The LLM call is a side effect outside Relay's
control. No protocol can make "call the provider" and "record that we did"
happen atomically: if the worker dies between the two, nothing can tell
whether the provider did the work. Systems that claim exactly-once *delivery*
either mean exactly-once *processing* within their own storage, or rely on
the side effect being idempotent.

**How results stay exactly-once.** Every state change is a conditional update
that includes the attempt number, e.g.
`UPDATE jobs SET state='succeeded' ... WHERE id=$1 AND state='running' AND attempt=$2`
([`internal/job/repository.go`](../internal/job/repository.go)). When a job is
reclaimed, its next attempt gets a higher number, so a slow, stale worker's
result matches no row and is discarded (`ErrStaleAttempt`).

**Consequences, measured.** In the 100,000-job chaos test with 26 worker kills,
182 jobs (0.18%) were executed twice, and every succeeded job still has exactly
one result, from the attempt Postgres recorded
([BENCHMARKS.md](BENCHMARKS.md#chaos-test-100000-jobs-while-workers-are-killed)).
The cost is extra provider calls, which a client can reduce further by passing
an idempotency key to providers that support one.

---

## 3. Postgres is the source of truth; Redis only carries IDs

**Context.** The job's state, attempts, result, error, tokens and cost must
survive anything, and be queryable by the API.

**Decision.** Postgres holds everything. A stream message contains only the
job ID. A worker always loads the job from Postgres, and the state there,
not the message, decides what happens (e.g. a message for a job that is no
longer `queued` is acknowledged and skipped).

**Why.** Postgres gives durability, constraints (the `CHECK` on states, the
unique index for idempotency) and transactions. Redis can then be treated as
a delivery mechanism: duplicates or stray messages are harmless, because
Postgres rejects every transition that isn't valid.

**The dual write.** Submitting a job writes to Postgres and then to Redis. If
the API crashes between the two, the job exists but nothing will deliver it.
Rather than an outbox table, the scheduler **sweeps** jobs that have been
`queued` for more than 10 minutes, or `scheduled` and long overdue, and enqueues
them again ([`scheduler.sweep`](../internal/scheduler/scheduler.go)). Redis
can't cheaply answer "is this job on a stream?", so a job that was there all
along gets a duplicate message, which workers skip. The threshold must exceed
normal queueing time.

**Write ordering for retries.** On a retryable failure the worker adds the job
to the delayed set *before* marking it `retrying` in Postgres. The reverse
order could leave a job `retrying` with nothing to re-queue it, if the worker
crashed in between. The scheduler never drops a delayed entry for a job that
is still `running`; that rule came from a race found by a flaky test.

---

## 4. Rate limiting: a shared token bucket in Lua, adapted with AIMD

**Context.** Providers limit requests per minute and tokens per minute *per
API key*, so the limit must hold across all workers together. When a provider
returns 429, Relay should slow down rather than keep hammering it.

**Decision.** Each provider has two token buckets in Redis, one for requests
and one for tokens. A **Lua script** ([`take.lua`](../internal/ratelimit/take.lua))
refills both for the time elapsed, and takes from both only if both have
enough. Otherwise it returns how long to wait.

- **Lua**, because Redis runs a script atomically. Two workers can't both see
  "1 token left" and both take it.
- **Redis's clock** (`TIME`) inside the script, so workers with drifting clocks
  still agree on how much has refilled.
- **Waiting, not dropping:** a worker that can't get a token waits
  (`Limiter.Wait`) while its heartbeat keeps the job alive. The call's own
  timeout starts only after the wait.
- **Oversized requests** (more tokens than the bucket holds) go through when
  the bucket is full and leave it in debt; otherwise they could never run.

**AIMD** ([`feedback.lua`](../internal/ratelimit/feedback.lua)): each provider
has a factor between 0.05 and 1 that scales its limits. A 429 halves it
(multiplicative decrease); each success adds 0.01 (additive increase). This is
the rule TCP uses for congestion control. It backs off fast when the provider
is overloaded, and probes back up slowly. A **cooldown** (2 s) stops many
workers that hit the same burst of 429s from each halving the rate.

**Consequences, measured.** With 10 concurrent callers the limiter allowed 49
calls in 3.904 s against a maximum of 49.04, never exceeding the limit in any
1-second window. With Relay configured at 30 req/s against a provider that
really allowed 10/s, the rate settled into the expected AIMD sawtooth
(roughly 7–14 req/s) and all 400 jobs succeeded. The step size trades fewer
429s for slower recovery.

---

## 5. Choosing the visibility timeout (2 minutes, heartbeat every 30 s)

**Context.** If a worker dies, its job should be reclaimed soon. But a healthy
worker in the middle of a 60-second LLM call must not have its job taken away.

**Decision.** Visibility timeout **2 minutes** (`RELAY_VISIBILITY_TIMEOUT`),
and workers **heartbeat every timeout/4 = 30 s** while a job runs, using
`XCLAIM ... JUSTID` to reset the message's idle time
([`worker.heartbeat`](../internal/worker/worker.go)).

**Reasoning.**
- Heartbeats decouple the timeout from job length: a job can run for 10
  minutes and is never reclaimed while its worker is alive. So the timeout only
  needs to cover *missed heartbeats*, not the longest LLM call.
- Four heartbeats per timeout means three in a row can fail (a Redis blip, a
  GC pause) before a healthy job is wrongly reclaimed.
- The cost of a longer timeout is recovery time after a crash: a dead worker's
  jobs wait up to 2 minutes. For jobs that already take 30–60 s, that is an
  acceptable delay; reclaiming a healthy job by mistake would instead double
  its cost.
- If a heartbeat finds the message no longer belongs to the worker, the worker
  cancels the job (`context.WithCancelCause(errLeaseLost)`) to stop spending
  tokens on it.

The chaos test uses 30 s so that reclaims happen within the run; the
reasoning is the same.

---

## 6. Retries: exponential backoff with full jitter

**Decision.** The wait before attempt *n+1* is a uniformly random time in
`[0, min(5 min, 1 s × 2^(n-1))]` ([`internal/retry/backoff.go`](../internal/retry/backoff.go)),
or the provider's `Retry-After` if that is longer. Timeouts, 5xx, 408 and 429
are retried. Other 4xx responses and invalid payloads are not, because sending
them again can only fail again.

**Why full jitter?** When a provider has a blip, many jobs fail at the same
moment. Fixed delays would make them all retry at the same moment too, in
synchronized waves. Random delays spread the retries out.

---

## 7. Idempotency enforced by the database

**Decision.** `Idempotency-Key` is stored with a partial unique index on
`(api_key_id, idempotency_key)`, and inserted with `ON CONFLICT DO NOTHING`;
if nothing was inserted, the original job is returned
([`Repository.Create`](../internal/job/repository.go)). A key reused for a
*different* request gets 422.

**Why not check in Go first?** "Look up the key, insert if absent" has a race:
two simultaneous requests both see nothing and both insert. The unique index
makes Postgres pick exactly one winner; the integration test fires 20
identical requests at once and finds exactly one row.
