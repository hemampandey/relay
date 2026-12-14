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
