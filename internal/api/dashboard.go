package api

import (
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/hemampandey/relay/internal/job"
)

const (
	defaultListLimit = 50
	maxListLimit     = 100
)

// allStates lists every valid state, for validating the ?state= filter.
var allStates = []job.State{
	job.StateScheduled, job.StateQueued, job.StateRunning, job.StateRetrying,
	job.StateSucceeded, job.StateDead, job.StateCancelled,
}

// handleList implements GET /v1/jobs?state=&limit=: the caller's most recent
// jobs, newest first.
func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	state := job.State(r.URL.Query().Get("state"))
	if state != "" && !slices.Contains(allStates, state) {
		writeError(w, http.StatusBadRequest, "unknown state "+strconv.Quote(string(state)))
		return
	}

	limit := defaultListLimit
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxListLimit {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and "+strconv.Itoa(maxListLimit))
			return
		}
		limit = n
	}

	jobs, err := s.repo.List(r.Context(), apiKeyIDFrom(r.Context()), state, limit)
	if err != nil {
		s.logger.Error("list jobs failed", "error", err)
		writeError(w, http.StatusInternalServerError, "could not list jobs")
		return
	}
	out := make([]jobResponse, 0, len(jobs)) // non-nil, so it encodes as [] not null
	for _, j := range jobs {
		out = append(out, toResponse(j))
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": out})
}

// statsResponse is the body of GET /v1/stats.
type statsResponse struct {
	// The caller's own jobs created in the last 24 hours, per state.
	JobsLast24h map[job.State]int `json:"jobs_last_24h"`
	// The queue as a whole (shared by all clients): how many jobs are
	// waiting for a worker, being worked on, or waiting for a retry/run_at.
	Queue struct {
		Waiting  int64 `json:"waiting"`
		InFlight int64 `json:"in_flight"`
		Delayed  int64 `json:"delayed"`
	} `json:"queue"`
	// Providers jobs may use.
	Providers []string `json:"providers"`
}

// handleStats implements GET /v1/stats, which feeds the dashboard.
func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	counts, err := s.repo.CountByState(r.Context(), apiKeyIDFrom(r.Context()), time.Now().Add(-24*time.Hour))
	if err != nil {
		s.logger.Error("count jobs failed", "error", err)
		writeError(w, http.StatusInternalServerError, "could not load stats")
		return
	}
	qs, err := s.queue.Stats(r.Context())
	if err != nil {
		s.logger.Error("queue stats failed", "error", err)
		writeError(w, http.StatusInternalServerError, "could not load stats")
		return
	}

	var resp statsResponse
	resp.JobsLast24h = map[job.State]int{}
	for _, st := range allStates { // include zeros, so the UI needn't guess
		resp.JobsLast24h[st] = counts[st]
	}
	for _, n := range qs.Waiting {
		resp.Queue.Waiting += n
	}
	for _, n := range qs.InFlight {
		resp.Queue.InFlight += n
	}
	resp.Queue.Delayed = qs.Delayed
	for p := range s.providers {
		resp.Providers = append(resp.Providers, p)
	}
	slices.Sort(resp.Providers) // map order is random; keep the output stable
	writeJSON(w, http.StatusOK, resp)
}
