package example_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func localTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// Match sdk/internal/wire.defaultHTTPClient: the severable wrapper must
	// not replace the SDK's runner-sized idle pool with the stdlib's two.
	transport.MaxIdleConnsPerHost = 64
	return transport
}

// Wrapping the runner's transport to cut its network must retain connection
// reuse across bursts, as the production SDK's default HTTP client does.
func TestLocalRunnerReusesConnectionsAcrossBursts(t *testing.T) {
	const callers = 16
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var connections atomic.Int64
	gates := []chan struct{}{make(chan struct{}), make(chan struct{})}
	entered := make(chan struct{}, callers)
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wave := 0
		if r.URL.Path == "/1" {
			wave = 1
		}
		entered <- struct{}{}
		select {
		case <-gates[wave]:
			_, _ = io.WriteString(w, "ok")
		case <-r.Context().Done():
		}
	}))
	s.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	s.Start()
	t.Cleanup(s.Close)
	transport := localTransport()
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}
	for wave := range gates {
		var workers sync.WaitGroup
		errs := make(chan error, callers)
		for range callers {
			workers.Go(func() {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/%d", s.URL, wave), nil)
				if err == nil {
					var res *http.Response
					res, err = client.Do(req)
					if err == nil {
						_, err = io.Copy(io.Discard, res.Body)
						err = errors.Join(err, res.Body.Close())
					}
				}
				errs <- err
			})
		}
		for range callers {
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("the burst did not reach the server:", ctx.Err())
			}
		}
		close(gates[wave])
		workers.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		if got := connections.Load(); got != callers {
			t.Fatalf("after burst %d: opened %d connections, want the original %d reused", wave, got, callers)
		}
	}
}
