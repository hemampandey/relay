//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/hemampandey/relay/internal/job"
	"github.com/hemampandey/relay/internal/queue"
)

// TestJobSucceedsEndToEnd proves the Phase 1 core path:
// POST /v1/jobs -> Postgres + Redis -> worker -> mock LLM -> succeeded.
func TestJobSucceedsEndToEnd(t *testing.T) {
	s := newStack(t, stackOptions{})

	// 1. Submit a job through the real HTTP API.
	body := `{"type":"llm.completion","provider":"mock",
	          "payload":{"model":"small","prompt":"Generate 5 MCQs about photosynthesis"}}`
	code, respBody := s.do(t, http.MethodPost, "/v1/jobs", testAPIKey, body)
	require.Equal(t, http.StatusAccepted, code, string(respBody))

	var submitted struct {
		ID    string    `json:"id"`
		State job.State `json:"state"`
	}
	require.NoError(t, json.Unmarshal(respBody, &submitted))
	require.Equal(t, job.StateQueued, submitted.State)

	// 2. Wait for the worker to finish it. Eventually re-checks the
	// condition every 100ms and fails if it isn't true within 10s.
	require.Eventually(t, func() bool {
		j, err := s.repo.Get(t.Context(), submitted.ID)
		return err == nil && j.State == job.StateSucceeded
	}, 10*time.Second, 100*time.Millisecond, "job never reached succeeded")

	// 3. Check everything the worker recorded.
	j, err := s.repo.Get(t.Context(), submitted.ID)
	require.NoError(t, err)
	require.Equal(t, 1, j.Attempt)
	require.Equal(t, 42, j.TokensOut)
	require.Positive(t, j.TokensIn)
	require.Contains(t, string(j.Result), "mock small completion")
	require.Nil(t, j.LastError)
	require.NotNil(t, j.StartedAt)
	require.NotNil(t, j.FinishedAt)

	// 4. The message was acknowledged: nothing is left pending in Redis.
	pending, err := s.rdb.XPending(t.Context(), queue.StreamName(job.PriorityNormal), queue.GroupName).Result()
	require.NoError(t, err)
	require.Zero(t, pending.Count)

	// 5. The API returns the finished job to its owner...
	code, _ = s.do(t, http.MethodGet, "/v1/jobs/"+submitted.ID, testAPIKey, "")
	require.Equal(t, http.StatusOK, code)

	// ...but pretends it doesn't exist for any other client.
	code, _ = s.do(t, http.MethodGet, "/v1/jobs/"+submitted.ID, "other-secret", "")
	require.Equal(t, http.StatusNotFound, code)

	// 6. The metrics recorded it. testutil.ToFloat64 reads a metric's
	// current value directly, without going through /metrics.
	require.InDelta(t, 1, testutil.ToFloat64(s.metrics.JobsEnqueued.WithLabelValues("normal")), 0)
	require.InDelta(t, 1, testutil.ToFloat64(s.metrics.JobsCompleted.WithLabelValues("succeeded")), 0)
	require.InDelta(t, j.CostUSD, testutil.ToFloat64(s.metrics.CostUSD.WithLabelValues("mock", "small")), 1e-9)
	require.Equal(t, 1, testutil.CollectAndCount(s.metrics.JobEndToEnd), "end-to-end histogram has a series")

	stats, err := s.queue.Stats(t.Context())
	require.NoError(t, err)
	require.Zero(t, stats.Waiting["normal"], "nothing left waiting")
	require.Zero(t, stats.InFlight["normal"], "nothing left in flight")
}

// do sends one request to the API and returns the status code and body.
func (s *stack) do(t *testing.T, method, path, apiKey, body string) (int, []byte) {
	t.Helper()
	code, _, respBody, err := s.send(t.Context(), method, path, apiKey, body, nil)
	require.NoError(t, err)
	return code, respBody
}

// send is do without the test assertions, so it can be called from
// goroutines other than the test's own (where require must not be used).
func (s *stack) send(ctx context.Context, method, path, apiKey, body string, headers map[string]string) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, s.apiURL+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("X-API-Key", apiKey)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, respBody, err
}
