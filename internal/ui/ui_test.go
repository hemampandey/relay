package ui

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIndexIsServedWithSecurityHeaders(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	New().Index(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), `<span class="wordmark">Relay</span>`)
	csp := rec.Header().Get("Content-Security-Policy")
	require.Contains(t, csp, "script-src 'self'", "scripts only from this origin")
	require.NotContains(t, csp, "unsafe-inline", "no inline scripts or styles")
	require.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"))
}

func TestAssets(t *testing.T) {
	t.Parallel()
	u := New()

	for _, path := range []string{"/assets/app.js", "/assets/app.css"} {
		rec := httptest.NewRecorder()
		u.Assets(rec, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, http.StatusOK, rec.Code, path)
		require.NotEmpty(t, rec.Body.String(), path)
	}

	// No directory listings, and nothing outside the embedded files.
	for _, path := range []string{"/assets/", "/assets/nope.js"} {
		rec := httptest.NewRecorder()
		u.Assets(rec, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, http.StatusNotFound, rec.Code, path)
	}
}
