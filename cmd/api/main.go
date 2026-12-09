// Command api runs Relay's HTTP API.
//
// Phase 0 only serves /healthz. The job endpoints arrive in Phase 1.
package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/hemampandey/relay/internal/config"
)

func main() {
	// main stays tiny: all real work happens in run, which returns an error
	// instead of calling os.Exit or log.Fatal deep inside the program.
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "api:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	srv := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: newRouter(),
		// Without a header timeout, a client that opens a connection and
		// sends headers very slowly can hold it open forever (Slowloris).
		ReadHeaderTimeout: 5 * time.Second,
	}

	logger.Info("api listening", "addr", cfg.HTTPAddr)
	// ListenAndServe blocks until the server stops. ErrServerClosed is the
	// normal result of a clean shutdown, so it is not treated as a failure.
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}
	return nil
}

// newRouter wires URL patterns to handlers. Keeping it separate from run
// lets tests exercise the routes without opening a real network port.
func newRouter() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handleHealthz)
	return mux
}

// handleHealthz is the liveness check: it answers 200 as long as the
// process is up. It deliberately does not check Redis or Postgres; that is
// the job of /readyz (Phase 1).
func handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}
