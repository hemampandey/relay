package api

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

// observe is middleware that times every request, records it in the
// relay_http_request_duration_seconds histogram, and writes an access log
// line.
func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// http.ResponseWriter doesn't let you read back the status code a
		// handler wrote, so wrap it in one that remembers.
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)

		elapsed := time.Since(start)
		status := ww.Status()
		if status == 0 {
			status = http.StatusOK // a handler that never calls WriteHeader sends 200
		}

		// Label with the route PATTERN ("/v1/jobs/{id}"), never the real
		// path ("/v1/jobs/7f3a..."): one series per job ID would make the
		// number of series grow without limit.
		route := chi.RouteContext(r.Context()).RoutePattern()
		if route == "" {
			route = "unmatched"
		}
		s.metrics.HTTPDuration.WithLabelValues(r.Method, route, strconv.Itoa(status)).Observe(elapsed.Seconds())

		// Debug level: at thousands of requests a second, an info line per
		// request would drown everything else. Set RELAY_LOG_LEVEL=debug to see them.
		s.logger.Debug("http request",
			"method", r.Method, "route", route, "path", r.URL.Path,
			"status", status, "duration_ms", float64(elapsed.Microseconds())/1000)
	})
}
