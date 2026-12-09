package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/hemampandey/relay/internal/config"
)

// newTestServer builds a Server with no database or Redis. That is enough
// for every route that fails before touching them (health, auth, bad JSON).
// Routes that need real storage are covered by the integration test.
func newTestServer() http.Handler {
	return New(Deps{
		Keys:   []config.APIKey{{ID: "tester", Secret: "secret-key"}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}).Routes()
}

func TestHealthz(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	newTestServer().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	require.JSONEq(t, `{"status":"ok"}`, rec.Body.String())
}

func TestAPIKeyRequired(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      string
		wantCode int
	}{
		{name: "no key", key: "", wantCode: http.StatusUnauthorized},
		{name: "wrong key", key: "nope", wantCode: http.StatusUnauthorized},
		// A valid key gets past auth and fails later on the empty body,
		// which proves the middleware let it through.
		{name: "valid key", key: "secret-key", wantCode: http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(""))
			if tc.key != "" {
				req.Header.Set("X-API-Key", tc.key)
			}
			rec := httptest.NewRecorder()
			newTestServer().ServeHTTP(rec, req)

			require.Equal(t, tc.wantCode, rec.Code)
		})
	}
}

func TestSubmitRejectsBadJSON(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"type": "llm.completion", "promt": "typo"}`))
	req.Header.Set("X-API-Key", "secret-key")
	rec := httptest.NewRecorder()
	newTestServer().ServeHTTP(rec, req)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "unknown field")
}
