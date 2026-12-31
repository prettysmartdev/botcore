package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/telemetry"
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
	cfg.InstallationKey = dbtest.Key
	app, err := NewApp(st, cfg, AppOptions{Logger: out.log()})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = app.Run(ctx) }()
	defer func() {
		cancel()
		<-done
		closeApp(t, app)
	}()
	for n := 1; n <= 2; n++ {
		st.out.Store(true)
		from := st.fail.Load()
		await.Until(t, "50 more calls to the database", func() bool {
			_, e := app.Commands.CreateThread(ctx, Local(), []string{"acme"}, nil, "r", "")
			code(t, "a call", e, CodeUnavailable)
			return st.fail.Load() >= from+50
		})
		st.out.Store(false)
		await.Until(t, "the log to say that the database is back", func() bool { return strings.Count(out.String(), "the database is back") >= n })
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
	beside := pace.NewTasks()
	defer beside.Close()
	log := watchOutages(beside, st, out.log().With("a", 1)).With("b", 2)
	log.Error("another error", "err", errors.New("oops"))
	if s := out.String(); !strings.Contains(s, `msg="another error" a=1 b=2 err=oops`) {
		t.Errorf("the log is %s", s)
	}
	log.Warn("a thread is locked", "err", store.ErrLocked)
	s := out.await(t, "a thread is locked")
	if !strings.Contains(s, "a=1 b=2 err=") || strings.Contains(s, "the database is") {
		t.Errorf("the log is\n%s", s)
	}
	beside.Close()
	log.Warn("after the end", slog.Any("err", store.ErrLocked))
	if s := out.String(); !strings.Contains(s, "after the end") {
		t.Errorf("the log is\n%s", s)
	}
}

// A line that was held back still says which trace it belongs to.
func TestHeldLinesKeepTheirTrace(t *testing.T) {
	st, out := &unplugged{Store: dbtest.Open(t).Store}, &output{}
	beside := pace.NewTasks()
	defer beside.Close()
	log := watchOutages(beside, st, slog.New(telemetry.LogHandler(out.log().Handler())))
	ctx := telemetry.Resume(t.Context(), "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	log.WarnContext(ctx, "a thread is locked", "err", store.ErrLocked)
	if s := out.await(t, "a thread is locked"); !strings.Contains(s, "trace_id=0af7651916cd43dd8448eb211c80319c") {
		t.Errorf("the log is\n%s", s)
	}
}

// scripted is a store that says what the test has it say, one call after the other.
type scripted struct {
	store.Store
	next []func() error
}

func (s *scripted) Token(context.Context, string) (model.Token, error) {
	say := s.next[0]
	s.next = s.next[1:]
	return model.Token{}, say()
}

// A mistake in the question is no answer of the database.
func TestMistakeIsNoAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		away := func() error { return model.ErrUnavailable }
		st, out := &scripted{next: []func() error{away, func() error { panic("a mistake of the test") }, away, func() error { return nil }}}, &output{}
		beside := pace.NewTasks()
		defer beside.Close()
		watchOutages(beside, st, out.log()).Error("a call", "err", model.ErrUnavailable)
		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()
		if s := out.String(); !strings.Contains(s, "the database is lost") || strings.Contains(s, "the database is back") {
			t.Errorf("the log after three questions is\n%s", s)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if s := out.String(); strings.Count(s, "the database is lost") != 1 || !strings.Contains(s, "the database is back") {
			t.Errorf("the log after the answer is\n%s", s)
		}
	})
}
