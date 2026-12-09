// Package api implements Relay's HTTP API.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/hemampandey/relay/internal/config"
	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/queue"
)

// maxBodyBytes caps request bodies so one client can't exhaust memory.
const maxBodyBytes = 1 << 20 // 1 MiB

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
	repo   *job.Repository
	queue  *queue.Queue
	db     pinger
	keys   []config.APIKey
	logger *slog.Logger
}

// Deps lists everything New needs. A struct keeps the call site readable
// as the list grows.
type Deps struct {
	Repo   *job.Repository
	Queue  *queue.Queue
	DB     pinger
	Keys   []config.APIKey
	Logger *slog.Logger
}

// New returns a Server built from its dependencies.
func New(d Deps) *Server {
	return &Server{repo: d.Repo, queue: d.Queue, db: d.DB, keys: d.Keys, logger: d.Logger}
}

// Routes returns the HTTP handler with every route registered.
func (s *Server) Routes() http.Handler {
	r := chi.NewRouter()
	// Recoverer turns a panic in a handler into a 500 instead of crashing
	// the whole process.
	r.Use(middleware.Recoverer)

	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)

	// Everything under /v1 requires a valid X-API-Key.
	r.Route("/v1", func(r chi.Router) {
		r.Use(s.requireAPIKey)
		r.Post("/jobs", s.handleSubmit)
		r.Get("/jobs/{id}", s.handleGet)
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

	nj, err := validateSubmit(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	nj.APIKeyID = apiKeyIDFrom(r.Context())

	j, err := s.repo.Create(r.Context(), nj)
	if err != nil {
		s.logger.Error("create job failed", "error", err)
		writeError(w, http.StatusInternalServerError, "could not save job")
		return
	}

	// Known gap (dual write): the job is saved in Postgres, but if Redis is
	// down this XADD fails and the job stays "queued" with no stream
	// message, so no worker will ever see it. Phase 3 adds a sweeper that
	// re-enqueues jobs stuck in "queued" for too long.
	if err := s.queue.Enqueue(r.Context(), j.ID, j.Priority); err != nil {
		s.logger.Error("enqueue job failed", "job_id", j.ID, "error", err)
		writeError(w, http.StatusServiceUnavailable, "job saved but could not be queued")
		return
	}

	s.logger.Info("job submitted", "job_id", j.ID, "api_key_id", j.APIKeyID, "priority", j.Priority)
	w.Header().Set("Location", "/v1/jobs/"+j.ID)
	// 202 Accepted: "I've taken your request, the work happens later."
	writeJSON(w, http.StatusAccepted, toResponse(j))
}

// handleGet implements GET /v1/jobs/{id}.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")

	j, err := s.repo.Get(r.Context(), id)
	if errors.Is(err, job.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		s.logger.Error("get job failed", "job_id", id, "error", err)
		writeError(w, http.StatusInternalServerError, "could not load job")
		return
	}

	// Clients may only see their own jobs. Answer 404, not 403, so a
	// caller can't even learn that another client's job ID exists.
	if j.APIKeyID != apiKeyIDFrom(r.Context()) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	writeJSON(w, http.StatusOK, toResponse(j))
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
