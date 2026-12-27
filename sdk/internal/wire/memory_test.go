package wire_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

func TestMemoryStream(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	c := wire.New(wire.Options{Handler: s.Handler})
	ctx, cancel := context.WithCancelCause(t.Context())
	got := make(chan any, 10)
	ended := make(chan error, 1)
	go func() {
		ended <- c.Work(ctx, wire.Hello{RunnerID: "r"}, wire.Notices{
			Opened: func() { got <- "opened" },
			Wake:   func(th core.ThreadID) { got <- th },
		})
	}()
	recv := func(want any) {
		t.Helper()
		select {
		case v := <-got:
			if v != want {
				t.Fatalf("got %v, want %v", v, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%v never arrived", want)
		}
	}
	// Each message arrives while the stream is open, not when it ends, and other
	// calls go on beside it.
	recv("opened")
	for i := range 3 {
		th := core.ThreadID(fmt.Sprint("th-", i))
		s.Send(wiretest.Notice{Wake: th})
		recv(th)
		if err := c.CancelTurn(t.Context(), "turn"); err != nil {
			t.Fatal(err)
		}
	}
	// The handler hears of the end of the caller's context.
	cancel(core.ErrCancelled)
	if err := <-ended; !errors.Is(err, core.ErrCancelled) {
		t.Errorf("Work returned %v", err)
	}
	wiretest.Wait(t, "the handler to return", func() bool { return s.Left() == 1 })

	// And the caller hears of the end of the handler.
	go func() {
		ended <- c.Work(t.Context(), wire.Hello{RunnerID: "r"}, wire.Notices{Opened: func() { got <- "opened" }})
	}()
	recv("opened")
	s.DropStream()
	if err := <-ended; !wire.IsTransport(err) {
		t.Errorf("Work returned %v", err)
	}
}

// A call whose context ends doesn't wait for a handler that is stuck.
func TestMemoryCancelledCall(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	c := wire.New(wire.Options{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		<-release
	})})
	ctx, cancel := context.WithCancel(t.Context())
	go func() { <-entered; cancel() }()
	if _, err := c.CreateThread(ctx, wire.NewThread{Runtime: "rt"}); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v", err)
	}
}

func TestMemoryLargeAndConcurrent(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	c := wire.New(wire.Options{Handler: s.Handler})
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			h := c.Held(wire.Lease{Thread: "th", Epoch: 1, RunnerID: "r"}, time.Minute) // a slow machine needs several seconds
			size := 1000
			if i%10 == 0 {
				size = 4 << 20
			}
			value, _ := json.Marshal(strings.Repeat(string(rune('a'+i%26)), size))
			step := wire.Begin{Turn: "turn", Key: fmt.Sprint(i), Effect: wire.Pure}
			if err := h.CommitStep(t.Context(), wire.Commit{Turn: step.Turn, Key: step.Key, Result: wire.Result{Value: value}}, false); err != nil {
				t.Error(err)
				return
			}
			// It comes back as it went.
			o, err := h.BeginStep(t.Context(), step)
			if err != nil || !reflect.DeepEqual(o.Result.Value, json.RawMessage(value)) {
				t.Errorf("step %d: %d bytes came back, want %d (%v)", i, len(o.Result.Value), len(value), err)
			}
		})
	}
	wg.Wait()
}

// A handler that breaks off in the middle of an answer looks like a broken
// connection, so the call is repeated.
func TestMemoryBrokenAnswer(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	calls := 0
	c := wire.New(wire.Options{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls++; calls == 1 {
			w.Header().Set("Content-Type", "application/proto")
			w.Header().Set("Content-Length", "10")
			_, _ = io.WriteString(w, "\x0a")
			panic(http.ErrAbortHandler)
		}
		s.Handler.ServeHTTP(w, r)
	})})
	if err := c.CancelTurn(t.Context(), "turn"); err != nil || calls != 2 {
		t.Errorf("%d calls, %v", calls, err)
	}
}

// ownDoor is a handler with another one for callers in its process.
type ownDoor struct{ http.Handler }

func (d ownDoor) InMemory() http.Handler { return d.Handler }
func (d ownDoor) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, "this is the door for a network", http.StatusTeapot)
}

func TestMemoryUsesItsOwnDoor(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	c := wire.New(wire.Options{Handler: ownDoor{s.Handler}})
	if err := c.CancelTurn(t.Context(), "turn"); err != nil {
		t.Error(err)
	}
}
