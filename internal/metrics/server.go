package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	// Importing net/http/pprof also registers its handlers on Go's global
	// DefaultServeMux. Relay never serves DefaultServeMux, so only the
	// explicit, opt-in routes in Serve are reachable.
	"net/http/pprof" //nolint:gosec // G108: see comment above
	"time"
)

// Serve runs a small internal HTTP server until ctx is cancelled. It
// exposes /metrics and, if withPprof is true, Go's profiler under
// /debug/pprof/. Every process runs one; it is never the public API port.
func (m *Metrics) Serve(ctx context.Context, addr string, withPprof bool, logger *slog.Logger) error {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.Handler())
	if withPprof {
		// pprof reveals internals and a CPU profile costs CPU while it runs,
		// so it is opt-in (RELAY_PPROF=true) and only on this internal port.
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile) // CPU profile
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("metrics listening", "addr", addr)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("metrics server on %s: %w", addr, err)
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
}
