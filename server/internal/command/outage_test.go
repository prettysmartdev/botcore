package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// unplugged is a store that can lose its database, for the calls that an idle
// instance makes.
type unplugged struct {
	store.Store
	out  atomic.Bool
	fail atomic.Int64
}

func (s *unplugged) err() error {
	if s.out.Load() {
		s.fail.Add(1)
		return fmt.Errorf("%w: no route to it", model.ErrUnavailable)
	}
	return nil
}

func (s *unplugged) Token(ctx context.Context, id string) (model.Token, error) {
	if err := s.err(); err != nil {
		return model.Token{}, err
	}
	return s.Store.Token(ctx, id)
}

func (s *unplugged) Ready(ctx context.Context, rs []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	if err := s.err(); err != nil {
		return nil, err
	}
	return s.Store.Ready(ctx, rs, runners, limit, perTenant)
}

func (s *unplugged) CreateThread(ctx context.Context, n store.NewThread) (model.Thread, error) {
	if err := s.err(); err != nil {
		return model.Thread{}, err
	}
	return s.Store.CreateThread(ctx, n)
}

func TestOneLineForALostDatabase(t *testing.T) {
	st, out := &unplugged{Store: dbtest.Open(t).Store}, &output{}
	cfg, _, err := config.Resolve(nil, func(k string) string { return map[string]string{"BOTCORE_SWEEP_INTERVAL": "10ms"}[k] })
	if err != nil {
		t.Fatal(err)
	}
	app, err := NewApp(st, cfg, AppOptions{Logger: out.log()})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = app.Run(ctx) }()
	defer func() { cancel(); <-done }()
	for n := 1; n <= 2; n++ {
		st.out.Store(true)
		for from, began := st.fail.Load(), time.Now(); st.fail.Load() < from+50; time.Sleep(time.Millisecond) {
			if time.Since(began) > 30*time.Second {
				t.Fatal("nobody asks the database")
			}
			_, e := app.Commands.CreateThread(ctx, Local(), []string{"acme"}, nil, "r", "")
			code(t, "a call", e, CodeUnavailable)
		}
		st.out.Store(false)
		for began := time.Now(); strings.Count(out.String(), "the database is back") < n; time.Sleep(5 * time.Millisecond) {
			if time.Since(began) > 30*time.Second {
				t.Fatalf("the log never says that it is back:\n%s", out)
			}
		}
		log := out.String()
		if lost, all := strings.Count(log, "the database is lost"), strings.Count(log, "\n"); lost != n || all != 2*n {
			t.Fatalf("after %d outages, the log is\n%s", n, log)
		}
	}
}

// Trouble that isn't an outage is still logged, though it has the same kind of
// error, and so is everything else.
func TestOtherLinesAreNotHeldBack(t *testing.T) {
	st, out := &unplugged{Store: dbtest.Open(t).Store}, &output{}
	life, end := context.WithCancel(t.Context())
	defer end()
	log := watchOutages(life, st, out.log().With("a", 1)).With("b", 2)
	log.Error("another error", "err", errors.New("oops"))
	if s := out.String(); !strings.Contains(s, `msg="another error" a=1 b=2 err=oops`) {
		t.Errorf("the log is %s", s)
	}
	log.Warn("a thread is locked", "err", store.ErrLocked)
	s := out.await(t, "a thread is locked")
	if !strings.Contains(s, "a=1 b=2 err=") || strings.Contains(s, "the database is") {
		t.Errorf("the log is\n%s", s)
	}
	end()
	log.Warn("after the end", slog.Any("err", store.ErrLocked))
	if s := out.String(); !strings.Contains(s, "after the end") {
		t.Errorf("the log is\n%s", s)
	}
}
