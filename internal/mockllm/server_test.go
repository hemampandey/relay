package mockllm

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func post(t *testing.T, h http.Handler) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/complete", strings.NewReader(`{"model":"small","prompt":"hello world"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestMockSucceedsByDefault(t *testing.T) {
	t.Parallel()
	rec := post(t, NewHandler(Config{TokensOut: 7}))
	require.Equal(t, http.StatusOK, rec.Code)
	require.JSONEq(t, `{"text":"mock small completion (11 chars of prompt)","tokens_in":3,"tokens_out":7}`, rec.Body.String())
}

// A rate of 1 makes the outcome certain, so these tests are deterministic.
func TestMockErrorRate(t *testing.T) {
	t.Parallel()
	rec := post(t, NewHandler(Config{ErrorRate: 1}))
	require.Equal(t, http.StatusInternalServerError, rec.Code)
}

func TestMockRateLimitSendsRetryAfter(t *testing.T) {
	t.Parallel()
	rec := post(t, NewHandler(Config{RateLimitRate: 1, RetryAfter: 2 * time.Second}))
	require.Equal(t, http.StatusTooManyRequests, rec.Code)
	require.Equal(t, "2", rec.Header().Get("Retry-After"))
}

func TestMockEnforcesRequestsPerMinute(t *testing.T) {
	t.Parallel()
	// 120/min = 2/s, and the bucket holds one second's worth: 2 requests.
	h := NewHandler(Config{RequestsPerMinute: 120})

	require.Equal(t, http.StatusOK, post(t, h).Code)
	require.Equal(t, http.StatusOK, post(t, h).Code)
	rec := post(t, h)
	require.Equal(t, http.StatusTooManyRequests, rec.Code)
	require.Equal(t, "1", rec.Header().Get("Retry-After"))
}

func TestMockRecordsRequests(t *testing.T) {
	t.Parallel()
	h := NewHandler(Config{RecordRequests: true, ErrorRate: 0})

	for _, id := range []string{"job-1:1", "job-2:1"} {
		req := httptest.NewRequest(http.MethodPost, "/v1/complete", strings.NewReader(`{"request_id":"`+id+`","model":"m","prompt":"p"}`))
		h.ServeHTTP(httptest.NewRecorder(), req)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/requests", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, `{"request_id":"job-1:1","outcome":"ok"}
{"request_id":"job-2:1","outcome":"ok"}
`, rec.Body.String())
}
