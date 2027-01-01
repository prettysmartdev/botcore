package command

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// lingering is a store whose reads take a second to notice that they have to end.
type lingering struct {
	store.Store
	inside, began atomic.Int64
}

func (s *lingering) read(ctx context.Context) error {
	s.began.Add(1)
	s.inside.Add(1)
	defer s.inside.Add(-1)
	<-ctx.Done()
	time.Sleep(time.Second)
	return ctx.Err()
}

func (*lingering) SetAnnouncer(func(context.Context, store.Committed)) {}
func (*lingering) SetLease(time.Duration)                              {}
func (*lingering) SetLimits(int)                                       {}
func (*lingering) CatchUps(most int) int                               { return most }
func (*lingering) Notifier() store.Notifier                            { return nil }
func (*lingering) Withdraw(context.Context, string) (bool, error)      { return true, nil }

func (*lingering) Submit(context.Context, string, store.Submission) (own store.Submitted, others []store.Submitted, err error) {
	own.ID, own.Turn = "row", model.Turn{ID: "row", Status: model.TurnPending}
	return own, nil, nil
}

func (s *lingering) Token(ctx context.Context, _ string) (model.Token, error) {
	return model.Token{}, s.read(ctx)
}
func (s *lingering) GoodTokens(ctx context.Context, _ []string) ([]string, error) {
	return nil, s.read(ctx)
}
func (s *lingering) TextSteps(ctx context.Context, _ []store.TextKey) ([]store.TextState, error) {
	return nil, s.read(ctx)
}
func (s *lingering) Decisions(ctx context.Context, _ []string) (map[string]store.Submitted, error) {
	return nil, s.read(ctx)
}

// What a call has begun can go on after it: a read that is shared with other
// calls. Whoever closes the App waits for it, because the database closes next.
func TestCloseWaitsForWhatCallsBegan(t *testing.T) {
	for name, call := range map[string]func(context.Context, *App){
		"the look after tokens": func(ctx context.Context, a *App) {
			_, _ = Identity{token: "x", access: a.Access}.Watch(ctx)
			<-ctx.Done()
		},
		"the question whether the database is there": func(ctx context.Context, a *App) {
			a.log.Error("a call", "err", model.ErrUnavailable)
			<-ctx.Done()
		},
		"the check of early text": func(ctx context.Context, a *App) {
			_ = a.eng.EarlyText(ctx, model.Lease{Thread: "t"}, "u", "k", 0, "hi")
		},
		"the look for decisions": func(ctx context.Context, a *App) {
			_, _ = a.eng.Submit(ctx, "t", store.Submission{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg, _, err := config.Resolve(nil, func(string) string { return "" })
				if err != nil {
					t.Fatal(err)
				}
				cfg.InstallationKey = dbtest.Key
				st := &lingering{}
				app, err := NewApp(st, cfg, AppOptions{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
				if err != nil {
					t.Fatal(err)
				}
				ctx, leave := context.WithCancel(t.Context())
				left := make(chan struct{})
				go func() { defer close(left); call(ctx, app) }()
				synctest.Wait()
				if n := st.inside.Load(); n != 1 {
					t.Fatalf("%d reads go on; want 1", n)
				}
				leave()
				<-left
				began := time.Now()
				if err := app.Close(); err != nil {
					t.Error(err)
				}
				if st.inside.Load() != 0 {
					t.Error("Close returned during the read")
				}
				if took := time.Since(began); took > time.Second {
					t.Errorf("Close took %v; want it to end the read", took)
				}
				// A call that hangs on gets no further either.
				reads := st.began.Load()
				late, over := context.WithTimeout(t.Context(), time.Minute)
				defer over()
				call(late, app)
				synctest.Wait()
				if n := st.began.Load() - reads; n != 0 {
					t.Errorf("%d reads after Close", n)
				}
			})
		})
	}
}

// hasty is a bridge that returns while a job is being stored.
type hasty struct{ brittle }

func (hasty) Receive(ctx context.Context, _ string, on driver.OnJob) error {
	go func() {
		_ = on(context.WithoutCancel(ctx), nil, driver.Job{ID: "1", Data: []byte(`{"thread_id": "t", "input": [{"role": "user", "text": "hi"}]}`)})
	}()
	<-ctx.Done()
	return nil
}

// storing is a store that takes a minute for a submit.
type storing struct {
	lingering
	now atomic.Bool
}

func (s *storing) Submit(context.Context, string, store.Submission) (own store.Submitted, others []store.Submitted, err error) {
	s.now.Store(true)
	time.Sleep(time.Minute)
	s.now.Store(false)
	return own, nil, model.ErrNotFound
}

func TestBridgesEndAfterTheirJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, _, err := config.Resolve(nil, func(string) string { return "" })
		if err != nil {
			t.Fatal(err)
		}
		cfg.InstallationKey = dbtest.Key
		st := &storing{}
		app, err := NewApp(st, cfg, AppOptions{Logger: slog.New(slog.DiscardHandler),
			Bridges: []BridgeOptions{{Bridge: hasty{}, Receive: []string{"in"}}}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); app.bridges.run(ctx) }()
		synctest.Wait()
		if !st.now.Load() {
			t.Fatal("the job isn't being stored")
		}
		cancel()
		<-done
		if st.now.Load() {
			t.Error("the bridges have ended while a job is being stored")
		}
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
}
