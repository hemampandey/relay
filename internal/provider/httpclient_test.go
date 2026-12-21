package provider

import (
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// countNewConnections runs `rounds` rounds of `concurrency` simultaneous
// requests through client and returns how many TCP connections the server
// saw opened.
func countNewConnections(t *testing.T, client *http.Client, concurrency, rounds int) int64 {
	t.Helper()
	var opened atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	// ConnState is called on every connection state change; StateNew means
	// a client just opened a TCP connection.
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	for range rounds {
		var wg sync.WaitGroup
		for range concurrency {
			wg.Go(func() {
				resp, err := client.Get(srv.URL)
				if err == nil {
					_ = resp.Body.Close()
				}
			})
		}
		wg.Wait()
	}
	return opened.Load()
}

func TestHTTPClientReusesConnections(t *testing.T) {
	t.Parallel()
	const concurrency, rounds = 32, 20 // 640 requests in total

	defaultClient := &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}
	withDefault := countNewConnections(t, defaultClient, concurrency, rounds)
	withTuned := countNewConnections(t, NewHTTPClient(concurrency), concurrency, rounds)
	t.Logf("TCP connections opened for %d requests: default client %d, tuned client %d",
		concurrency*rounds, withDefault, withTuned)

	// The tuned client opens about one connection per concurrent call and
	// then reuses them; the default keeps only 2 and re-dials the rest.
	//
	// The bound is 2x concurrency, not exactly concurrency: a connection
	// goes back to the pool asynchronously after its response body is
	// closed, so on a slow machine (a 2-4 CPU CI runner) the next round
	// can start before every connection is back and dial a few extra.
	// Over 100 runs on 2 CPUs the worst case was 46 (tuned) against 571
	// (default), so the gap this test protects stays more than 10x.
	require.LessOrEqual(t, withTuned, int64(2*concurrency))
	require.Greater(t, withDefault, int64(5*concurrency))
}
