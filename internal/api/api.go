// Package api implements Relay's HTTP API.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/hemampandey/relay/internal/config"
	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/metrics"
	"github.com/hemampandey/relay/internal/queue"
)

const (
	// maxBodyBytes caps request bodies so one client can't exhaust memory.
	maxBodyBytes = 1 << 20 // 1 MiB
	// dlqPageSize is how many dead jobs GET /v1/dlq returns at most.
	dlqPageSize = 100
	// maxIdempotencyKeyLen bounds the Idempotency-Key header. Keys are
	// stored and indexed, so an unbounded key would let a client bloat the
	// database and its unique index. 255 fits any UUID or hash a client
	// might reasonably use.
	maxIdempotencyKeyLen = 255
)

// pinger is a one-method interface for readiness checks. Both *pgxpool.Pool
// and *queue.Queue already have a Ping(ctx) error method, so both satisfy
// it without any extra code. Go idiom: define small interfaces where they
// are *used*, not where the types are defined.
type pinger interface {
	Ping(ctx context.Context) error
}

// Server holds the API's dependencies. Handlers are methods on Server, so
// they reach the repository and queue through s instead of global variables.
type Server struct {
	repo      *job.Repository
	queue     *queue.Queue
	db        pinger
	keys      []config.APIKey
	providers map[string]bool
	metrics   *metrics.Metrics
	logger    *slog.Logger
}

// Deps lists everything New needs. A struct keeps the call site readable
// as the list grows.
type Deps struct {
	Repo  *job.Repository
	Queue *queue.Queue
	DB    pinger
	Keys  []config.APIKey
	// Providers lists the provider names jobs may use, e.g. ["mock"].
	// Empty means just "mock".
	Providers []string
	Metrics   *metrics.Metrics
	Logger    *slog.Logger
}

// New returns a Server built from its dependencies.
func New(d Deps) *Server {
	if len(d.Providers) == 0 {
		d.Providers = []string{"mock"}
	}
	providers := make(map[string]bool, len(d.Providers))
	for _, p := range d.Providers {
		providers[p] = true
	}
	return &Server{
		repo: d.Repo, queue: d.Queue, db: d.DB, keys: d.Keys,
		providers: providers, metrics: d.Metrics, logger: d.Logger,
	}
}

// Routes returns the HTTP handler with every route registered.
func (s *Server) Routes() http.Handler {
	r := chi.NewRouter()
	// Recoverer turns a panic in a handler into a 500 instead of crashing
	// the whole process.
	r.Use(middleware.Recoverer)
	r.Use(s.observe)

	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)
	r.Method(http.MethodGet, "/metrics", s.metrics.Handler())

	// Everything under /v1 requires a valid X-API-Key.
	r.Route("/v1", func(r chi.Router) {
		r.Use(s.requireAPIKey)
		r.Post("/jobs", s.handleSubmit)
		r.Get("/jobs/{id}", s.handleGet)
		r.Post("/jobs/{id}/cancel", s.handleCancel)
		r.Get("/dlq", s.handleListDLQ)
		r.Post("/dlq/{id}/retry", s.handleRetryDLQ)
	})
	return r
}

// handleHealthz is the liveness check: 200 as long as the process is up.
func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleReadyz is the readiness check: 200 only if Postgres and Redis both
// answer. A load balancer stops sending traffic to an instance that is
// alive but not ready.
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	// context.WithTimeout returns a child context that is cancelled after
	// 2 seconds. Passing it to Ping means a hung database can't hang this
	// request. cancel must always be called to release the timer.
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	checks := map[string]pinger{"postgres": s.db, "redis": s.queue}
	status := map[string]string{}
	code := http.StatusOK
	for name, p := range checks {
		if err := p.Ping(ctx); err != nil {
			s.logger.Warn("readiness check failed", "dependency", name, "error", err)
			status[name] = "down"
			code = http.StatusServiceUnavailable
			continue
		}
		status[name] = "up"
	}
	writeJSON(w, code, status)
}

// handleSubmit implements POST /v1/jobs.
func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // a typo like "promt" becomes a 400, not silently ignored

	var req submitRequest
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}

	nj, err := validateSubmit(req, time.Now(), s.providers)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	nj.APIKeyID = apiKeyIDFrom(r.Context())

	// Idempotency-Key lets a client safely retry a submit (after a timeout,
	// or a double-click) without creating a second job.
	nj.IdempotencyKey = r.Header.Get("Idempotency-Key")
	if len(nj.IdempotencyKey) > maxIdempotencyKeyLen {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("Idempotency-Key must be at most %d characters", maxIdempotencyKeyLen))
		return
	}

	j, created, err := s.repo.Create(r.Context(), nj)
	if err != nil {
		s.logger.Error("create job failed", "error", err)
		writeError(w, http.StatusInternalServerError, "could not save job")
		return
	}

	if !created {
		// The key was used before. Reusing a key for a DIFFERENT request is
		// almost certainly a client bug, so say so instead of quietly
		// returning an unrelated job.
		if !sameRequest(j, nj) {
			writeError(w, http.StatusUnprocessableEntity, "Idempotency-Key was already used for a different request")
			return
		}
		// Same request again: return the original job, and don't enqueue
		// it a second time.
		w.Header().Set("Idempotent-Replayed", "true")
		w.Header().Set("Location", "/v1/jobs/"+j.ID)
		writeJSON(w, http.StatusAccepted, toResponse(j))
		return
	}

	// Dual write: the job is saved in Postgres; now add it to Redis. If this
	// fails (or we crash right here), the job is "queued" in Postgres but
	// on no stream. The scheduler's sweeper finds such jobs and enqueues
	// them, so the client can be told the job was accepted regardless.
	if j.State == job.StateScheduled {
		err = s.queue.ScheduleAt(r.Context(), j.ID, *j.RunAt)
	} else {
		err = s.queue.Enqueue(r.Context(), j.ID, j.Priority)
	}
	if err != nil {
		s.logger.Error("enqueue job failed; the sweeper will retry it", "job_id", j.ID, "error", err)
	}

	s.metrics.JobsEnqueued.WithLabelValues(string(j.Priority)).Inc()
	s.logger.Info("job submitted", "job_id", j.ID, "api_key_id", j.APIKeyID, "priority", j.Priority, "state", j.State)
	w.Header().Set("Location", "/v1/jobs/"+j.ID)
	// 202 Accepted: "I've taken your request, the work happens later."
	writeJSON(w, http.StatusAccepted, toResponse(j))
}

// handleGet implements GET /v1/jobs/{id}.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	j, ok := s.loadOwnJob(w, r)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, toResponse(j))
}

// handleCancel implements POST /v1/jobs/{id}/cancel.
func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	j, ok := s.loadOwnJob(w, r)
	if !ok {
		return
	}
	// First check: a clear message for the common case.
	if !job.CanTransition(j.State, job.StateCancelled) {
		writeError(w, http.StatusConflict, fmt.Sprintf("job is %s and can no longer be cancelled", j.State))
		return
	}

	// Second check, inside the UPDATE itself: a worker might have started
	// the job in the moment since we loaded it.
	cancelled, err := s.repo.Cancel(r.Context(), j.ID)
	if errors.Is(err, job.ErrNotClaimable) {
		writeError(w, http.StatusConflict, "job started before it could be cancelled")
		return
	}
	if err != nil {
		s.logger.Error("cancel job failed", "job_id", j.ID, "error", err)
		writeError(w, http.StatusInternalServerError, "could not cancel job")
		return
	}
	// Any stream message or delayed-set entry for this job is left in
	// place: the worker or scheduler will see "cancelled" and skip it.
	//
	// TODO(me): cancellations are invisible on the dashboard. Count them:
	//   1. In internal/metrics/metrics.go, add a `JobsCancelled prometheus.Counter`
	//      named "relay_jobs_cancelled_total" (copy how JobsReclaimed is made
	//      and registered).
	//   2. Increment it here with s.metrics.JobsCancelled.Inc().
	//   3. In integration/reliability_test.go's TestCancelScheduledJob, assert
	//      it is 1 with testutil.ToFloat64 (see TestStuckJobIsReclaimed).
	s.logger.Info("job cancelled", "job_id", j.ID)
	writeJSON(w, http.StatusOK, toResponse(cancelled))
}

// handleListDLQ implements GET /v1/dlq: the caller's dead jobs, newest first.
func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	jobs, err := s.repo.ListDead(r.Context(), apiKeyIDFrom(r.Context()), dlqPageSize)
	if err != nil {
		s.logger.Error("list dead jobs failed", "error", err)
		writeError(w, http.StatusInternalServerError, "could not list dead jobs")
		return
	}
	out := make([]jobResponse, 0, len(jobs)) // non-nil, so it encodes as [] not null
	for _, j := range jobs {
		out = append(out, toResponse(j))
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": out})
}

// handleRetryDLQ implements POST /v1/dlq/{id}/retry.
func (s *Server) handleRetryDLQ(w http.ResponseWriter, r *http.Request) {
	j, ok := s.loadOwnJob(w, r)
	if !ok {
		return
	}
	if j.State != job.StateDead {
		writeError(w, http.StatusConflict, fmt.Sprintf("job is %s; only dead jobs can be retried", j.State))
		return
	}

	requeued, err := s.repo.RequeueDead(r.Context(), j.ID)
	if errors.Is(err, job.ErrNotClaimable) {
		writeError(w, http.StatusConflict, "job is no longer dead")
		return
	}
	if err != nil {
		s.logger.Error("requeue dead job failed", "job_id", j.ID, "error", err)
		writeError(w, http.StatusInternalServerError, "could not retry job")
		return
	}
	if err := s.queue.Enqueue(r.Context(), requeued.ID, requeued.Priority); err != nil {
		s.logger.Error("enqueue retried job failed", "job_id", j.ID, "error", err)
		writeError(w, http.StatusServiceUnavailable, "job requeued but could not be queued")
		return
	}
	s.logger.Info("dead job retried", "job_id", j.ID, "max_attempts", requeued.MaxAttempts)
	writeJSON(w, http.StatusAccepted, toResponse(requeued))
}

// loadOwnJob loads the job named in the URL and checks the caller owns it.
// On failure it has already written the error response and returns false.
func (s *Server) loadOwnJob(w http.ResponseWriter, r *http.Request) (job.Job, bool) {
	id := chi.URLParam(r, "id")

	j, err := s.repo.Get(r.Context(), id)
	if errors.Is(err, job.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return job.Job{}, false
	}
	if err != nil {
		s.logger.Error("get job failed", "job_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "could not load job")
		return job.Job{}, false
	}

	// Clients may only see their own jobs. Answer 404, not 403, so a
	// caller can't even learn that another client's job ID exists.
	if j.APIKeyID != apiKeyIDFrom(r.Context()) {
		writeError(w, http.StatusNotFound, "job not found")
		return job.Job{}, false
	}
	return j, true
}

// sameRequest reports whether an existing job was created from the same
// request as nj. Payloads are compared after decoding, because Postgres
// stores JSONB in its own normalised format (key order, spacing).
func sameRequest(existing job.Job, nj job.NewJob) bool {
	var a, b job.CompletionPayload
	if json.Unmarshal(existing.Payload, &a) != nil || json.Unmarshal(nj.Payload, &b) != nil {
		return false
	}
	return a == b && // structs whose fields are all comparable can use ==
		existing.Type == nj.Type &&
		existing.Provider == nj.Provider &&
		existing.Priority == nj.Priority &&
		existing.MaxAttempts == nj.MaxAttempts
}

// writeJSON sends v as a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError sends {"error": msg}.
func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
