package example_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/example/agent"
	"github.com/prettysmartdev/botcore/example/fakes"
	"github.com/prettysmartdev/botcore/example/probe"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/installation"
	"github.com/prettysmartdev/botcore/testkit"
)

// databases runs a test on SQLite, and on Postgres if there is one.
func databases(t *testing.T, test func(t *testing.T, url string)) {
	t.Run("sqlite", func(t *testing.T) { test(t, testkit.SQLite(t, "")) })
	if os.Getenv("BOTCORE_TEST_DATABASE_URL") != "" {
		t.Run("postgres", func(t *testing.T) { test(t, testkit.Database(t, "example")) })
	}
}

// embed runs botcore and a runner in this process, on a database that may hold
// an earlier run's threads. stop stops both in order, and is called at the end
// of the test if it wasn't before.
func embed(t *testing.T, url string, cfg runtime.Config) (c *client.Client, stop func()) {
	t.Helper()
	return embedWith(t, server.Options{DatabaseURL: url}, cfg)
}

// instKey is the installation key of every botcore in this process. Each database here is
// new, so they can share one.
var instKey = installation.NewKey()

// embedWith is embed with options for botcore.
func embedWith(t *testing.T, opts server.Options, cfg runtime.Config) (c *client.Client, stop func()) {
	t.Helper()
	log := slog.New(slog.DiscardHandler)
	opts.Logger, opts.InstallationKey = log, instKey
	if err := server.Migrate(t.Context(), opts); err != nil {
		t.Fatal(err)
	}
	botcore, err := server.New(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	background := func(run func(context.Context) error) (stop func()) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- run(ctx) }()
		return func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}
	stopServing := background(botcore.Run)
	cfg.Handler, cfg.Logger = botcore.Handler(), log
	stopRunner := background(func(ctx context.Context) error { return runtime.Run(ctx, cfg) })
	stopped := false
	stop = func() {
		if !stopped {
			stopped = true
			stopRunner()
			stopServing()
		}
	}
	t.Cleanup(stop)
	return client.New(client.Config{Handler: botcore.Handler()}), stop
}

// The example's turn, with everything in one process.
func TestEmbeddedTurn(t *testing.T) {
	databases(t, func(t *testing.T, url string) {
		svc := fakes.Local()
		c, _ := embed(t, url, runtime.Config{Runtimes: []runtime.Runtime{agent.Order(svc, agent.Hooks{}), agent.Check(svc, agent.Hooks{})}})
		if status, _, err := driveOrder(testContext(t), c, "order-1"); err != nil || status != "done" {
			t.Errorf("the turn ended as %q, %v", status, err)
		}
	})
}

// A client in this process follows threads under a grant, and gets no more than
// that, while turns run and the limit on a tenant's turns holds.
func TestEmbeddedSubscribeWithGrant(t *testing.T) {
	databases(t, func(t *testing.T, url string) {
		ctx := testContext(t)
		dir := t.TempDir()
		c, _ := embedWith(t, server.Options{DatabaseURL: url, Getenv: func(k string) string {
			return map[string]string{"BOTCORE_MAX_TENANT_TURNS": "1"}[k]
		}}, runtime.Config{Runtimes: []runtime.Runtime{&probe.Runtime{ID: "probe", Dir: dir, Runner: "r", Caps: runtime.Capabilities{Replay: true, Park: true}}}})
		thread := func(tiers ...string) core.ThreadID {
			return must(c.Create(ctx, client.NewThread{Scope: tiers, Runtime: "probe"}))(t)
		}
		mine, other := thread("acme", "eng"), thread("acme2", "eng")
		reader := c.WithGrant(core.Grant{Scope: core.Scope{"acme"}, Verbs: []core.Verb{core.Read}})
		for _, tc := range []struct {
			sel  client.Selector
			want error
		}{
			{client.Under("acme2"), core.ErrDenied},
			{client.AnyOf(client.Under("acme"), client.Under("acme2")), core.ErrDenied},
			{client.Thread(other), core.ErrNotFound},
		} {
			for u, err := range reader.Subscribe(tc.sel, client.Now()).Updates(ctx) {
				if !errors.Is(err, tc.want) {
					t.Fatalf("%+v: %+v, %v; want %v", tc.sel, u, err, tc.want)
				}
			}
		}
		following, stop := context.WithCancel(ctx)
		defer stop()
		var seen []string
		for u, err := range reader.Subscribe(client.Under("acme"), client.Now()).Updates(following) {
			if err != nil {
				t.Fatal(err)
			}
			if u.Live && seen == nil {
				seen = []string{}
				must(c.Submit(ctx, other, client.Input{Text: "say other"}))(t)
				must(c.Submit(ctx, mine, client.Input{Text: "hold gate; say hi"}))(t)
				if _, err := c.Submit(ctx, mine, client.Input{Text: "say more"}); !errors.Is(err, core.ErrBusy) {
					t.Errorf("a turn over the tenant's limit: %v", err)
				}
				if err := probe.Open(dir, "gate"); err != nil {
					t.Fatal(err)
				}
			}
			if u.Event == nil {
				continue
			}
			if u.Event.Thread != mine {
				t.Fatalf("an event of another tenant: %+v", u.Event)
			}
			if seen = append(seen, u.Event.Type); u.Event.Type == "turn.ended" {
				break
			}
		}
		if len(seen) < 3 {
			t.Errorf("saw %v", seen)
		}
	})
}

// A program that stops the runner before botcore gives its threads up, so the
// next start has them at once, with what was paused. The leases are longer than
// the test, so nothing here can come from one that ran out.
func TestEmbeddedStopAndStart(t *testing.T) {
	databases(t, func(t *testing.T, url string) {
		ctx, dir := testContext(t), t.TempDir()
		start := func(name string) (*client.Client, func()) {
			return embed(t, url, runtime.Config{RunnerID: name, IdleTimeout: time.Hour, Runtimes: []runtime.Runtime{
				&probe.Runtime{ID: "probe", Dir: dir, Runner: name, Caps: runtime.Capabilities{Replay: true, Park: true}},
			}})
		}
		c, stop := start("first")
		idle, a := newThread(ctx, t, c, "probe", "say one")
		wantEnd(ctx, t, c, idle, a[0], "done")
		busy, b := newThread(ctx, t, c, "probe", "say one; hold gate")
		waitType(ctx, t, c, busy, "said")
		began := time.Now()
		stop()

		if err := probe.Open(dir, "gate"); err != nil {
			t.Fatal(err)
		}
		c, _ = start("second")
		wantEnd(ctx, t, c, busy, b[0], "done")
		wantEnd(ctx, t, c, idle, submit(ctx, t, c, idle, "say two"), "done")
		if took := time.Since(began); took > 25*time.Second {
			t.Errorf("it took %v, so a lease had to run out", took)
		}
		calls := must(probe.Calls(dir))(t)
		i := slices.IndexFunc(calls, func(call probe.Call) bool {
			return call.Runner == "second" && call.What == "open" && call.Thread == idle
		})
		if i < 0 || calls[i].Refs["snap"].Value != "first after 1" {
			t.Errorf("the second start didn't restore what the first paused: %+v", calls)
		}
	})
}

// The whole process is killed while a turn waits for its approval, and started
// again. No finished step runs a second time.
func TestFailureEmbeddedRestart(t *testing.T) {
	e := newEnv(t, envOptions{embedded: true, leaseTTL: time.Second})
	ctx := testContext(t)
	c := e.client(0)
	th, turns := newThread(ctx, t, c, "order", "order-1")
	waitType(ctx, t, c, th, "turn.parked")
	e.botcores[0].kill()
	testkit.Until(ctx, t, "the restart", func() bool {
		e.botcores[0].mu.Lock()
		defer e.botcores[0].mu.Unlock()
		return e.botcores[0].starts > 1
	})
	if got := must(retry(ctx, func() (client.Answered, error) {
		return c.Answer(ctx, th, turns[0], "approve", map[string]bool{"approve": true})
	}))(t); !got.Accepted {
		t.Error("the answer was not accepted")
	}
	wantEnd(ctx, t, c, th, turns[0], "done")
	if n := e.svc.Charges("order-1"); n != 1 {
		t.Errorf("%d charges", n)
	}
	// The plan, one for each of the two checks, and the summary.
	if n := e.svc.ModelCalls(); n != 4 {
		t.Errorf("%d model calls, want 4", n)
	}
}
