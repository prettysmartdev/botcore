package instances

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/operator/internal/scaling"
)

const all = `# HELP botcore_store_generation The generation.
# TYPE botcore_store_generation gauge
botcore_store_generation 3.8111e+18
# TYPE botcore_schema_outdated gauge
botcore_schema_outdated 1
# TYPE botcore_runtime_turns_ready gauge
botcore_runtime_turns_ready{runtime_id="r_a"} 7
botcore_runtime_turns_ready{runtime_id="other"} 100
# TYPE botcore_runtime_turns_running gauge
botcore_runtime_turns_running{runtime_id="r_a"} 2
botcore_runtime_turns_running{runtime_id="r_b"} 1
# TYPE botcore_runtime_oldest_ready_seconds gauge
botcore_runtime_oldest_ready_seconds{runtime_id="r_a"} 1.5
# TYPE go_goroutines gauge
go_goroutines 5
`

func TestRead(t *testing.T) {
	for name, tt := range map[string]struct {
		body string
		code int
		want Reading
		err  bool
	}{
		"everything": {body: all, code: 200, want: Reading{Generation: 3.8111e18, Outdated: true, Runtimes: map[string]scaling.Load{
			"r_a": {Ready: 7, Running: 2, Oldest: 1500 * time.Millisecond}, "r_b": {Running: 1}, "other": {Ready: 100}}}},
		"nothing yet":  {body: "# TYPE botcore_schema_outdated gauge\nbotcore_schema_outdated 0\n", code: 200},
		"an error":     {body: "no", code: 503, err: true},
		"a redirect":   {body: "", code: 302, err: true},
		"not metrics":  {body: "<html>", code: 200, err: true},
		"nothing runs": {body: "# TYPE botcore_runtime_turns_ready gauge\nbotcore_runtime_turns_ready{runtime_id=\"r\"} 3\n", code: 200},
	} {
		t.Run(name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.code)
				_, _ = w.Write([]byte(tt.body))
			}))
			defer s.Close()
			got, err := NewHTTP().Read(t.Context(), s.URL)
			if (err != nil) != tt.err || !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %+v, %v", got, err)
			}
		})
	}
}

// endless is a server that never stops to answer. It counts what it has written.
func endless(t *testing.T, head, piece string) (url string, written *atomic.Int64) {
	written = &atomic.Int64{}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(head))
		for all := bytes.Repeat([]byte(piece), 32<<10/len(piece)+1); ; {
			n, err := w.Write(all)
			written.Add(int64(n))
			if err != nil {
				return
			}
		}
	}))
	t.Cleanup(s.Close)
	return s.URL, written
}

// However much an instance answers, the operator takes only a few MiB for it.
func TestReadIsBounded(t *testing.T) {
	const slack = 16 << 20 // what the sockets and both ends of HTTP take
	for name, tt := range map[string]struct {
		piece string
		reads int64
	}{
		"a line without an end": {"x", longest},
		"what it needs":         {"botcore_runtime_turns_ready{runtime_id=\"r_a\"} 7\n", most},
		"what it doesn't need":  {"botcore_calls_total{tenant_id=\"t_a\"} 7\n", largest},
	} {
		t.Run(name, func(t *testing.T) {
			url, written := endless(t, all, tt.piece)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			got, err := NewHTTP().Read(t.Context(), url)
			runtime.ReadMemStats(&after)
			if err == nil || !reflect.DeepEqual(got, Reading{}) {
				t.Errorf("got %+v, %v", got, err)
			}
			if !errors.Is(err, errTooLarge) && !errors.Is(err, context.DeadlineExceeded) { // a slow machine
				t.Errorf("it says %v", err)
			}
			if n := written.Load(); n > tt.reads+slack {
				t.Errorf("%d MiB were read", n>>20)
			}
			// All of it together, also what was free again at once.
			if n := after.TotalAlloc - before.TotalAlloc; n > slack+4*most {
				t.Errorf("reading took %d MiB of memory", n>>20)
			}
		})
	}
}
