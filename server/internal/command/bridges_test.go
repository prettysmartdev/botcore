package command

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// What a bridge and botcore do together is in server/driver/bridgetest.

// brittle is a bridge whose Receive fails each time.
type brittle chan string

func (brittle) Info() driver.BridgeInfo                        { return driver.BridgeInfo{Name: "brittle"} }
func (brittle) Send(context.Context, string, driver.Job) error { return nil }
func (b brittle) Receive(ctx context.Context, queue string, _ driver.OnJob) error {
	select {
	case b <- queue:
	case <-ctx.Done():
	}
	return errors.New("no connection")
}

// Receive is called again after it failed, until botcore stops.
func TestBridgeStartsAgain(t *testing.T) {
	calls := make(brittle)
	b := &bridges{all: []BridgeOptions{{Bridge: calls, Receive: []string{"in"}}}, ids: []Identity{Local()}, retry: time.Millisecond,
		log: slog.New(slog.DiscardHandler)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); b.run(ctx) }()
	for range 3 {
		if q := await.Get(t, "Receive to be called again", calls); q != "in" {
			t.Errorf("Receive was called for the queue %q", q)
		}
	}
	cancel()
	<-done
}

// How often botcore looks for work has nothing to do with how long it waits after a
// failure.
func TestBridgeStartsAgainWhateverTheSweep(t *testing.T) {
	cfg, _, err := config.Resolve(nil, func(k string) string { return map[string]string{"BOTCORE_SWEEP_INTERVAL": "1h"}[k] })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	calls := make(brittle)
	app, err := NewApp(dbtest.Open(t).Store, cfg, AppOptions{Logger: slog.New(slog.DiscardHandler),
		Bridges: []BridgeOptions{{Bridge: calls, Receive: []string{"in"}}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeApp(t, app) })
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); app.bridges.run(ctx) }()
	defer func() { cancel(); <-done }()
	for n := range 3 {
		select {
		case <-calls:
		case <-time.After(30 * time.Second):
			t.Fatalf("Receive was called %d times; want it again after each failure", n)
		}
	}
}

// A job that can't become a turn is refused before it gets to the store.
func TestBridgeRefusesJobs(t *testing.T) {
	r := func(id, data string) error {
		return (&bridges{}).submit(t.Context(), Local(), nil, "b", "q", driver.Job{ID: id, Data: json.RawMessage(data)})
	}
	for name, err := range map[string]error{
		"no id":   r("", `{"thread_id":"x","input":[{"role":"user","text":"hi"}]}`),
		"no JSON": r("j", `hello`), "no data": r("j", ``), "a wrong type": r("j", `{"thread_id":7}`),
	} {
		var e *Error
		if !errors.As(err, &e) || e.Code != CodeInvalid {
			t.Errorf("a job with %s: %v; want CodeInvalid", name, err)
		}
	}
}

func TestCheckBridges(t *testing.T) {
	q, st := make(brittle), dbtest.Open(t).Store
	cfg, _, err := config.Resolve(nil, func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	build := func(all ...BridgeOptions) error {
		_, err := NewApp(st, cfg, AppOptions{Bridges: all})
		return err
	}
	if err := build(BridgeOptions{Bridge: q, Receive: []string{"in", "in2"}, Send: []string{"out"}}); err != nil {
		t.Fatal(err)
	}
	for name, all := range map[string][]BridgeOptions{
		"no driver":                     {{Receive: []string{"in"}}},
		"no queues":                     {{Bridge: q}},
		"a queue to receive from twice": {{Bridge: q, Receive: []string{"in"}}, {Bridge: q, Receive: []string{"in"}}},
		"a grant without a scope":       {{Bridge: q, Receive: []string{"in"}, Grant: &Grant{Verbs: []Verb{VerbWrite}}}},
		"a grant that can't submit":     {{Bridge: q, Receive: []string{"in"}, Grant: &Grant{Scope: model.Scope{"a"}, Verbs: []Verb{VerbRead}}}},
		"a queue for both ways":         {{Bridge: q, Receive: []string{"in", "both"}, Send: []string{"both"}}},
		"both ways over two bridges":    {{Bridge: q, Receive: []string{"both"}}, {Bridge: q, Send: []string{"both"}}},
		"a queue twice":                 {{Bridge: q, Send: []string{"out"}}, {Bridge: q, Send: []string{"out"}}},
	} {
		if build(all...) == nil {
			t.Errorf("NewApp accepted a bridge with %s", name)
		}
	}
}

// clumsy is a bridge that panics each time that it is told to receive.
type clumsy struct{ brittle }

func (c clumsy) Receive(ctx context.Context, queue string, on driver.OnJob) error {
	_ = c.brittle.Receive(ctx, queue, on)
	panic("a mistake of the test")
}

func TestMistakeInABridge(t *testing.T) {
	calls, log := make(brittle), &strings.Builder{}
	b := &bridges{all: []BridgeOptions{{Bridge: clumsy{calls}, Receive: []string{"in"}}}, ids: []Identity{Local()}, retry: time.Millisecond,
		log: slog.New(slog.NewTextHandler(log, nil))}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); b.run(ctx) }()
	for range 3 {
		await.Get(t, "Receive to be called again", calls)
	}
	cancel()
	<-done
	if !strings.Contains(log.String(), "a mistake in botcore was caught") || !strings.Contains(log.String(), "queue=in") {
		t.Errorf("the log says %q; want the mistake, with the queue", log)
	}
}
