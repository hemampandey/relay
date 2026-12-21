// Command checker verifies Relay's guarantees after a chaos run.
//
// It reads the final state of every job from Postgres, the queue from
// Redis, and the mock LLM's log of every request it received, then checks:
//
//  1. Nothing was lost: every submitted job exists and is in a final state
//     (succeeded or dead).
//  2. Every succeeded job has exactly one recorded result, and it came from
//     a provider call that really succeeded for that job's recorded attempt.
//  3. Redis is clean: no message waiting, in flight or delayed.
//
// It also measures (but does not fail on) the duplicate execution rate:
// how many jobs the provider worked on more than once. Delivery is
// at-least-once, so this can be above zero after crashes.
//
// Usage: go run ./chaos/checker -expect 100000 -out report.json
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hemampandey/relay/internal/mockllm"
	"github.com/hemampandey/relay/internal/queue"
)

// Report is everything the checker found. It is also written as JSON.
type Report struct {
	Expected int            `json:"expected_jobs"`
	InDB     int            `json:"jobs_in_postgres"`
	States   map[string]int `json:"jobs_by_state"`

	// Guarantee 1: nothing lost.
	Missing    int            `json:"missing_jobs"`   // submitted but never stored
	NotFinal   int            `json:"jobs_not_final"` // stored but stuck before succeeded/dead
	LostTotal  int            `json:"lost_jobs"`      // Missing + NotFinal
	DeadJobs   int            `json:"dead_jobs"`      // final, but failed permanently
	DeadReason map[string]int `json:"dead_by_error"`

	// Guarantee 2: one valid result per succeeded job.
	SucceededWithoutResult  int `json:"succeeded_without_result"`
	ResultWithoutProviderOK int `json:"result_not_backed_by_a_successful_call"`
	OverAttempted           int `json:"jobs_over_max_attempts"`

	// Guarantee 3: Redis drained.
	Waiting  int64 `json:"redis_waiting"`
	InFlight int64 `json:"redis_in_flight"`
	Delayed  int64 `json:"redis_delayed"`

	// Measured, not a pass/fail condition.
	ProviderCalls            int            `json:"provider_calls"`
	CallsByOutcome           map[string]int `json:"provider_calls_by_outcome"`
	JobsExecutedMoreThanOnce int            `json:"jobs_executed_more_than_once"`
	ExtraExecutions          int            `json:"extra_executions"`
	DuplicateExecutionRate   float64        `json:"duplicate_execution_rate"`

	Passed   bool     `json:"passed"`
	Failures []string `json:"failures"`
}

func main() {
	var (
		dbURL     = flag.String("db", "postgres://relay:relay@localhost:5432/relay?sslmode=disable", "Postgres URL")
		redisAddr = flag.String("redis", "localhost:6379", "Redis address")
		mockURL   = flag.String("mock", "http://localhost:9000", "mock LLM base URL")
		expect    = flag.Int("expect", 0, "number of jobs that were submitted")
		out       = flag.String("out", "", "write the JSON report to this file")
	)
	flag.Parse()

	r, err := check(context.Background(), *dbURL, *redisAddr, *mockURL, *expect)
	if err != nil {
		fmt.Fprintln(os.Stderr, "checker:", err)
		os.Exit(2)
	}
	printSummary(r)
	if *out != "" {
		b, _ := json.MarshalIndent(r, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o600); err != nil {
			fmt.Fprintln(os.Stderr, "checker: write report:", err)
			os.Exit(2)
		}
	}
	if !r.Passed {
		os.Exit(1)
	}
}

func check(ctx context.Context, dbURL, redisAddr, mockURL string, expect int) (Report, error) {
	r := Report{
		Expected:       expect,
		States:         map[string]int{},
		DeadReason:     map[string]int{},
		CallsByOutcome: map[string]int{},
	}

	// --- Provider side: what the mock LLM actually saw. ------------------
	// executions[jobID] counts calls where the provider did the work: it
	// answered successfully, or the caller vanished mid-call (a real
	// provider would still have done, and billed, that work).
	executions := map[string]int{}
	okAttempts := map[string]bool{} // "jobID:attempt" -> answered successfully
	records, err := readRequestLog(ctx, mockURL)
	if err != nil {
		return r, err
	}
	for _, rec := range records {
		r.ProviderCalls++
		r.CallsByOutcome[rec.Outcome]++
		jobID, _, _ := strings.Cut(rec.RequestID, ":")
		if rec.Outcome == mockllm.OutcomeOK || rec.Outcome == mockllm.OutcomeClientGone {
			executions[jobID]++
		}
		if rec.Outcome == mockllm.OutcomeOK {
			okAttempts[rec.RequestID] = true
		}
	}

	// --- Postgres: the source of truth. ------------------------------------
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return r, fmt.Errorf("connect to postgres: %w", err)
	}
	defer pool.Close()

	rows, err := pool.Query(ctx, `
		SELECT id::text, state, attempt, max_attempts, result IS NOT NULL, coalesce(last_error, '')
		FROM jobs`)
	if err != nil {
		return r, fmt.Errorf("read jobs: %w", err)
	}
	for rows.Next() {
		var (
			id, state, lastErr   string
			attempt, maxAttempts int
			hasResult            bool
		)
		if err := rows.Scan(&id, &state, &attempt, &maxAttempts, &hasResult, &lastErr); err != nil {
			return r, fmt.Errorf("scan job: %w", err)
		}
		r.InDB++
		r.States[state]++

		switch state {
		case "succeeded":
			if !hasResult {
				r.SucceededWithoutResult++
			}
			// The saved result must come from a call that succeeded for
			// exactly the attempt Postgres recorded. If a stale attempt's
			// result had overwritten a newer one, this would not match.
			if !okAttempts[fmt.Sprintf("%s:%d", id, attempt)] {
				r.ResultWithoutProviderOK++
			}
		case "dead":
			r.DeadJobs++
			r.DeadReason[shorten(lastErr)]++
		default:
			r.NotFinal++
		}

		// No job may run more attempts than it was allowed. A reclaimed
		// job's attempt counter keeps climbing, so a bug in reclaiming or
		// retrying would show up here as attempt > max_attempts.
		if attempt > maxAttempts {
			r.OverAttempted++
		}

		if executions[id] > 1 {
			r.JobsExecutedMoreThanOnce++
			r.ExtraExecutions += executions[id] - 1
		}
	}
	if err := rows.Err(); err != nil {
		return r, fmt.Errorf("read jobs: %w", err)
	}
	if expect > r.InDB {
		r.Missing = expect - r.InDB
	}
	r.LostTotal = r.Missing + r.NotFinal
	if r.InDB > 0 {
		r.DuplicateExecutionRate = float64(r.JobsExecutedMoreThanOnce) / float64(r.InDB)
	}

	// --- Redis: nothing left behind. ----------------------------------------
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer func() { _ = rdb.Close() }()
	stats, err := queue.New(rdb).Stats(ctx)
	if err != nil {
		return r, fmt.Errorf("read queue stats: %w", err)
	}
	for _, n := range stats.Waiting {
		r.Waiting += n
	}
	for _, n := range stats.InFlight {
		r.InFlight += n
	}
	r.Delayed = stats.Delayed

	// --- Verdict. -------------------------------------------------------------
	fail := func(cond bool, format string, args ...any) {
		if cond {
			r.Failures = append(r.Failures, fmt.Sprintf(format, args...))
		}
	}
	fail(expect == 0, "-expect was not given, so lost jobs can't be counted")
	fail(r.Missing > 0, "%d submitted jobs are missing from Postgres", r.Missing)
	fail(r.NotFinal > 0, "%d jobs are not in a final state", r.NotFinal)
	fail(r.SucceededWithoutResult > 0, "%d succeeded jobs have no result", r.SucceededWithoutResult)
	fail(r.ResultWithoutProviderOK > 0, "%d results don't match a successful provider call for that attempt", r.ResultWithoutProviderOK)
	fail(r.OverAttempted > 0, "%d jobs ran more attempts than their max_attempts", r.OverAttempted)
	fail(r.Waiting+r.InFlight+r.Delayed > 0, "Redis still holds %d waiting, %d in-flight and %d delayed jobs", r.Waiting, r.InFlight, r.Delayed)
	r.Passed = len(r.Failures) == 0
	return r, nil
}

// readRequestLog downloads the mock's request log (NDJSON).
func readRequestLog(ctx context.Context, mockURL string) ([]mockllm.Record, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, mockURL+"/v1/requests", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch mock request log: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch mock request log: HTTP %d (is MOCK_RECORD=true?)", resp.StatusCode)
	}

	var records []mockllm.Record
	sc := bufio.NewScanner(resp.Body) // reads one line at a time
	for sc.Scan() {
		var rec mockllm.Record
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			return nil, fmt.Errorf("parse request log line: %w", err)
		}
		records = append(records, rec)
	}
	return records, sc.Err()
}

func shorten(s string) string {
	if len(s) > 60 {
		return s[:60] + "..."
	}
	return s
}

func printSummary(r Report) {
	verdict := "PASSED"
	if !r.Passed {
		verdict = "FAILED"
	}
	fmt.Printf(`Relay chaos check: %s

Jobs submitted:            %d
Jobs in Postgres:          %d   %v
Lost (missing or stuck):   %d
Dead (failed permanently): %d   %v
Succeeded without result:  %d
Result not from a successful call for its attempt: %d
Jobs over max_attempts:    %d
Redis left over:           waiting %d, in flight %d, delayed %d

Provider calls:            %d   %v
Jobs executed more than once: %d of %d (%.3f%%), %d extra executions
`,
		verdict, r.Expected, r.InDB, r.States, r.LostTotal, r.DeadJobs, r.DeadReason,
		r.SucceededWithoutResult, r.ResultWithoutProviderOK, r.OverAttempted, r.Waiting, r.InFlight, r.Delayed,
		r.ProviderCalls, r.CallsByOutcome, r.JobsExecutedMoreThanOnce, r.InDB, 100*r.DuplicateExecutionRate, r.ExtraExecutions)
	for _, f := range r.Failures {
		fmt.Println("FAIL:", f)
	}
}
