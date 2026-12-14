package api

import (
	"encoding/json"
	"time"

	"github.com/hemampandey/relay/internal/job"
)

// jobResponse is the JSON shape clients see. It is separate from job.Job
// so the database model can change without breaking the public API, and
// so internal fields (like api_key_id) are never exposed by accident.
//
// `omitempty` leaves a field out of the JSON when it is empty or nil.
type jobResponse struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Provider    string          `json:"provider"`
	Priority    job.Priority    `json:"priority"`
	State       job.State       `json:"state"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"max_attempts"`
	Payload     json.RawMessage `json:"payload"`
	Result      json.RawMessage `json:"result,omitempty"`
	LastError   *string         `json:"last_error,omitempty"`
	TokensIn    int             `json:"tokens_in"`
	TokensOut   int             `json:"tokens_out"`
	CostUSD     float64         `json:"cost_usd"`
	RunAt       *time.Time      `json:"run_at,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	FinishedAt  *time.Time      `json:"finished_at,omitempty"`
}

func toResponse(j job.Job) jobResponse {
	return jobResponse{
		ID:          j.ID,
		Type:        j.Type,
		Provider:    j.Provider,
		Priority:    j.Priority,
		State:       j.State,
		Attempt:     j.Attempt,
		MaxAttempts: j.MaxAttempts,
		Payload:     j.Payload,
		Result:      j.Result,
		LastError:   j.LastError,
		TokensIn:    j.TokensIn,
		TokensOut:   j.TokensOut,
		CostUSD:     j.CostUSD,
		RunAt:       j.RunAt,
		CreatedAt:   j.CreatedAt,
		StartedAt:   j.StartedAt,
		FinishedAt:  j.FinishedAt,
	}
}
