package wire_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/proto/gen/botcore/v1/botcorev1connect"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

// stalledOpening models an in-flight connection to a service with no endpoints.
// The service is healthy for the next attempt, but this attempt needs cancelling.
type stalledOpening struct {
	next http.RoundTripper
	once sync.Once
}

func (s *stalledOpening) RoundTrip(r *http.Request) (*http.Response, error) {
	first := false
	s.once.Do(func() { first = true })
	if first {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return s.next.RoundTrip(r)
}

func stalledClient(t *testing.T) *http.Client {
	t.Helper()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: &stalledOpening{next: tr}}
}

func TestSubscribeAbandonsStalledOpening(t *testing.T) {
	f := &feeds{script: []func(func(string, int64)) error{
		func(send func(string, int64)) error { send("1.1", 1); return nil },
	}}
	_, h := botcorev1connect.NewClientServiceHandler(f)
	srv := httptest.NewServer(h)
	defer srv.Close()
	c := wire.New(wire.Options{URL: srv.URL, HTTPClient: stalledClient(t)})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var got []int64
	err := c.Subscribe(ctx, wire.Subscribe{Selector: wire.Selector{Thread: "th"}, Beginning: true}, func(u wire.Update) bool {
		if u.Event != nil {
			got = append(got, u.Event.Seq)
		}
		return false
	})
	if err != nil || !reflect.DeepEqual(got, []int64{1}) {
		t.Fatalf("a stalled opening prevented recovery to the healthy service: events=%v, error=%v", got, err)
	}
}

func TestWorkAbandonsStalledOpening(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	c := wire.New(wire.Options{URL: s.URL, HTTPClient: stalledClient(t)})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	err := c.Work(ctx, wire.Hello{RunnerID: "r"}, wire.Notices{Opened: func() { t.Error("the stalled opening said it was open") }})
	if ctx.Err() != nil || !wire.IsTransport(err) {
		t.Fatalf("an opening must return a retryable transport failure before exhausting the caller: caller=%v, error=%v", ctx.Err(), err)
	}
}

func TestOpenedSubscriptionOutlivesOpeningBudget(t *testing.T) {
	f := &feeds{script: []func(func(string, int64)) error{
		func(send func(string, int64)) error {
			send("1.1", 1)
			time.Sleep(4 * time.Second)
			send("1.2", 2)
			return nil
		},
	}}
	c := serveFeeds(t, f)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var got []int64
	err := c.Subscribe(ctx, wire.Subscribe{Selector: wire.Selector{Thread: "th"}, Beginning: true}, func(u wire.Update) bool {
		if u.Event != nil {
			got = append(got, u.Event.Seq)
		}
		return len(got) < 2
	})
	if err != nil || !reflect.DeepEqual(got, []int64{1, 2}) {
		t.Fatalf("the opening budget ended an established subscription: events=%v, error=%v", got, err)
	}
}

func TestOpenedWorkOutlivesOpeningBudget(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var got core.ThreadID
	err := dial(s).Work(ctx, wire.Hello{RunnerID: "r"}, wire.Notices{
		Opened: func() {
			go func() {
				select {
				case <-time.After(4 * time.Second):
					s.Send(wiretest.Notice{Wake: "th"})
				case <-ctx.Done():
				}
			}()
		},
		Wake: func(th core.ThreadID) { got = th; cancel() },
	})
	if got != "th" || !errors.Is(err, context.Canceled) {
		t.Fatalf("the opening budget ended an established work stream: wake=%q, error=%v", got, err)
	}
}
