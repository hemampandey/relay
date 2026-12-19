package api

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/hemampandey/relay/internal/job"
)

func TestValidateSubmit(t *testing.T) {
	t.Parallel()

	// valid returns a request that passes validation. Each test case starts
	// from it and breaks exactly one thing, so a failure points at one rule.
	valid := func() submitRequest {
		return submitRequest{
			Type:     job.TypeLLMCompletion,
			Provider: "mock",
			Payload:  json.RawMessage(`{"model":"small","prompt":"hello"}`),
		}
	}
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) // fixed, so results never vary
	at := func(d time.Duration) *time.Time { t := now.Add(d); return &t }

	tests := []struct {
		name      string
		modify    func(r *submitRequest) // changes the valid request
		wantErr   string
		wantState job.State // checked only when set
	}{
		{name: "valid request", modify: func(*submitRequest) {}, wantState: job.StateQueued},
		{name: "high priority", modify: func(r *submitRequest) { r.Priority = "high" }},
		{name: "wrong type", modify: func(r *submitRequest) { r.Type = "email" }, wantErr: "type must be"},
		{name: "unknown provider", modify: func(r *submitRequest) { r.Provider = "acme" }, wantErr: "unknown provider"},
		{name: "bad priority", modify: func(r *submitRequest) { r.Priority = "urgent" }, wantErr: "priority must be"},
		{name: "future run_at is scheduled", modify: func(r *submitRequest) { r.RunAt = at(time.Hour) }, wantState: job.StateScheduled},
		{name: "past run_at runs now", modify: func(r *submitRequest) { r.RunAt = at(-time.Hour) }, wantState: job.StateQueued},
		{name: "run_at too far ahead", modify: func(r *submitRequest) { r.RunAt = at(31 * 24 * time.Hour) }, wantErr: "within 30 days"},
		{name: "missing payload", modify: func(r *submitRequest) { r.Payload = nil }, wantErr: "payload is required"},
		{name: "missing model", modify: func(r *submitRequest) { r.Payload = json.RawMessage(`{"prompt":"hi"}`) }, wantErr: "payload.model"},
		{name: "missing prompt", modify: func(r *submitRequest) { r.Payload = json.RawMessage(`{"model":"small"}`) }, wantErr: "payload.prompt"},
		{name: "unknown payload field", modify: func(r *submitRequest) {
			r.Payload = json.RawMessage(`{"model":"small","prompt":"hi","temp":1}`)
		}, wantErr: "unknown field"},
		{name: "max_attempts too low", modify: func(r *submitRequest) { r.MaxAttempts = -1 }, wantErr: "max_attempts must be between 1 and 20"},
		{name: "max_attempts too high", modify: func(r *submitRequest) { r.MaxAttempts = 21 }, wantErr: "max_attempts must be between 1 and 20"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			req := valid()
			tc.modify(&req)

			nj, err := validateSubmit(req, now, map[string]bool{"mock": true})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, defaultMaxAttempts, nj.MaxAttempts)
			require.NotEmpty(t, nj.Priority)
			if tc.wantState != "" {
				require.Equal(t, tc.wantState, nj.State)
			}
		})
	}
}
