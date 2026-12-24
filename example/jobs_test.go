package example_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/bridgetest"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
)

// The suites run from another module than the server's, as that of a driver is.
func TestDriverSuites(t *testing.T) {
	t.Run("queue", func(t *testing.T) {
		queuetest.Run(t, func(t *testing.T, _ string) driver.Queue {
			return queuetest.NewThrowaway(t, queuetest.Mode{Copies: 2, Late: time.Millisecond})
		})
	})
	t.Run("bridge", func(t *testing.T) {
		bridgetest.Run(t, func(t *testing.T, url string) (driver.Bridge, bridgetest.App) {
			q := openTable(t, url, false)
			return q, q
		})
	})
}

func openTable(t *testing.T, url string, sharesTx bool) *bridgetest.Table {
	t.Helper()
	q, err := bridgetest.OpenTable(t.Context(), url, sharesTx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.Close)
	return q
}

// mailer is an agent whose turns send the app two jobs: one with a step and one
// with their end.
var mailer = scripted{name: "mailer", run: func(ctx context.Context, _ runtime.Thread, tn runtime.Turn) error {
	text := tn.Input()[0].Text
	if _, err := tn.Step(ctx, "greet", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
		s.Send("mail", "greeting", text)
		return nil, nil
	}); err != nil {
		return err
	}
	tn.Send("mail", "summary", map[string]string{"of": text})
	return nil
}}

// A job of the app becomes a turn, and what the turn's code sends with the SDK
// comes back as jobs. Everything but the queue is real.
func TestJobsThroughTheSDK(t *testing.T) {
	databases(t, func(t *testing.T, url string) {
		for _, shares := range []bool{true, false} {
			t.Run(fmt.Sprintf("SharesTx %v", shares), func(t *testing.T) {
				ctx := testContext(t)
				table := openTable(t, url, shares)
				opts := server.Options{DatabaseURL: url,
					Bridges: []server.Bridge{{Driver: table, Receive: []string{"greet"}, Send: []string{"mail"}}}}
				if !shares {
					// The least that a deployment can have behind botcore.
					opts.Queue = queuetest.NewThrowaway(t, queuetest.Mode{Copies: 2, Late: 5 * time.Millisecond})
				}
				c, stop := embedWith(t, opts, runtime.Config{Runtimes: []runtime.Runtime{mailer}})
				defer stop() // before the table is closed
				before := len(must(table.Jobs(ctx, "mail"))(t))
				th := must(c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Runtime: "mailer"}))(t)
				must(table.Put(ctx, "greet", json.RawMessage(`{"thread_id":"`+string(th)+`","input":[{"role":"user","text":"ada"}]}`)))(t)

				var got []driver.Job
				eventually(ctx, t, "both jobs", func() bool {
					got = must(table.Jobs(ctx, "mail"))(t)[before:]
					return len(got) >= 2
				})
				if len(got) != 2 || got[0].Kind != "greeting" || string(got[0].Data) != `"ada"` ||
					got[1].Kind != "summary" || strings.ReplaceAll(string(got[1].Data), " ", "") != `{"of":"ada"}` {
					t.Errorf("the app got the jobs %+v", got)
				}
				if left := must(table.Jobs(ctx, "greet"))(t); len(left) != 0 {
					t.Errorf("the turn's own job is still there: %+v", left)
				}
			})
		}
	})
}

// The process is killed after a turn's end is committed, either before its job
// is out or when the queue has it and botcore doesn't know. After the restart
// the job is there once, with the ID it had, and the turn didn't run again.
func TestFailureKilledBeforeDelivery(t *testing.T) {
	for _, shares := range []bool{true, false} {
		for _, when := range []string{"before", "after"} {
			t.Run(fmt.Sprintf("SharesTx %v, %s the send", shares, when), func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				e := newEnv(t, envOptions{jobs: true, leaseTTL: time.Second, env: []string{
					"BOTCORE_OUTBOX_REDELIVERY=2s", "EXAMPLE_JOBS_DIR=" + dir, "EXAMPLE_JOBS_KILL=" + when,
					fmt.Sprintf("EXAMPLE_JOBS_SHARES_TX=%v", shares)}})
				ctx, c := testContext(t), e.client(0)
				table := openTable(t, e.dsn, false)
				th := must(retry(ctx, func() (core.ThreadID, error) {
					return c.Create(ctx, client.NewThread{Scope: core.Scope{"acme"}, Runtime: "closer"})
				}))(t)
				turn := must(retry(ctx, func() (client.Submitted, error) {
					return c.Submit(ctx, th, client.Input{Text: "x", Key: "k"})
				}))(t).Turn

				var sends []string
				eventually(ctx, t, "the job was sent after the restart", func() bool {
					raw, _ := os.ReadFile(filepath.Join(dir, "sends"))
					sends = strings.Fields(string(raw))
					return len(sends) >= 2 && len(must(table.Jobs(ctx, "mail"))(t)) > 0
				})
				evs, _ := wantEnd(ctx, t, c, th, turn, "done")
				if n := countStarts(evs, turn); n != 1 {
					t.Errorf("the turn started %d times, so its end was not committed before the kill", n)
				}
				jobs := must(table.Jobs(ctx, "mail"))(t)
				if len(jobs) != 1 || jobs[0].Kind != "closed" || string(jobs[0].Data) != "7" {
					t.Fatalf("the app has the jobs %+v; want one", jobs)
				}
				for _, id := range sends {
					if id != jobs[0].ID {
						t.Errorf("the job was sent with the IDs %q and arrived as %s", sends, jobs[0].ID)
						break
					}
				}
			})
		}
	}
}

// killer is a bridge that kills its process with the first job it is sent.
type killer struct {
	driver.Bridge
	dir, when string
}

func (k killer) Send(ctx context.Context, tx driver.Tx, queue string, j driver.Job) error {
	f, err := os.OpenFile(filepath.Join(k.dir, "sends"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	at, err := f.Seek(0, 2)
	if err == nil {
		_, err = fmt.Fprintln(f, j.ID)
	}
	if err != nil {
		return err
	}
	if at == 0 && k.when == "before" {
		die()
	}
	if err := k.Bridge.Send(ctx, tx, queue, j); err != nil {
		return err
	}
	if at == 0 {
		die()
	}
	return nil
}

func die() {
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

// jobsProcess is the program that TestFailureKilledBeforeDelivery starts: this
// test binary, as botcore and a runner in one process with a bridge.
func jobsProcess() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts := server.Options{Getenv: os.Getenv}
	if err := server.Migrate(ctx, opts); err != nil {
		return err
	}
	table, err := bridgetest.OpenTable(ctx, os.Getenv("BOTCORE_DATABASE_URL"), os.Getenv("EXAMPLE_JOBS_SHARES_TX") == "true")
	if err != nil {
		return err
	}
	opts.Bridges = []server.Bridge{{Send: []string{"mail"},
		Driver: killer{table, os.Getenv("EXAMPLE_JOBS_DIR"), os.Getenv("EXAMPLE_JOBS_KILL")}}}
	botcore, err := server.New(ctx, opts)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", os.Getenv("BOTCORE_LISTEN"))
	if err != nil {
		return err
	}
	slog.Info("botcore is serving", "listen", ln.Addr().String())
	ended := make(chan error, 3)
	go func() { ended <- botcore.Run(ctx) }()
	go func() { ended <- http.Serve(ln, botcore.Handler()) }()
	go func() {
		ended <- runtime.Run(ctx, runtime.Config{Handler: botcore.Handler(), Logger: slog.Default(),
			Runtimes: []runtime.Runtime{scripted{name: "closer", run: func(_ context.Context, _ runtime.Thread, tn runtime.Turn) error {
				tn.Send("mail", "closed", 7)
				return nil
			}}}})
	}()
	return cmp.Or(<-ended, errors.New("a part of the process stopped"))
}
