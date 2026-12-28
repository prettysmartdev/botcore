package runner

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
)

// A runner that starts stops what an earlier one left running in the sessions
// of botcore threads, and nothing else on the daemon.
func TestCleanAtStart(t *testing.T) {
	d := daemontest.Start(t)
	api := d.Client()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	started := make(chan string, 4)
	d.Agent(func(ctx context.Context, run *daemontest.Run) error {
		started <- run.Prompt
		<-ctx.Done()
		return ctx.Err()
	})
	session := func(key string, labels map[string]string) string {
		t.Helper()
		s, err := api.CreateSession(ctx, key, daemon.NewSession{Repo: "https://example.com/a/b", Branch: "b-" + key, Labels: labels})
		if err != nil {
			t.Fatal(err)
		}
		for {
			got, err := api.Session(ctx, s.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Setup == daemon.SetupReady {
				return s.ID
			}
			time.Sleep(time.Millisecond)
		}
	}
	submit := func(sess, prompt string) string {
		t.Helper()
		c, err := api.Submit(ctx, prompt, daemon.NewCommand{Session: sess, Agent: "claude", Prompt: prompt, Profile: "p-" + prompt})
		if err != nil {
			t.Fatal(err)
		}
		return c.ID
	}
	ours := session("ours", map[string]string{LabelThread: "thread-1"})
	theirs := session("theirs", map[string]string{"other/owner": "someone"})
	running, queued := submit(ours, "running"), submit(ours, "queued")
	foreign := submit(theirs, "foreign")
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("the commands did not start")
		}
	}

	o := Options{Poll: 2 * time.Millisecond}
	n, err := Clean(ctx, api, o)
	if err != nil || n != 2 {
		t.Fatalf("Clean = %d, %v, want 2 commands stopped", n, err)
	}
	for _, id := range []string{running, queued} {
		if c, err := api.Command(ctx, id); err != nil || c.Status != daemon.Cancelled {
			t.Errorf("a command of the thread's session is %q, %v, want it cancelled", c.Status, err)
		}
	}
	if c, err := api.Command(ctx, foreign); err != nil || c.Ended() {
		t.Errorf("a command of somebody else's session is %q, %v, want it left alone", c.Status, err)
	}
	if alive := d.Alive(); len(alive) != 1 || alive[0] != foreign {
		t.Errorf("alive after the clean-up: %v, want only the other session's command", alive)
	}
	// With nothing left, it does nothing.
	if n, err := Clean(ctx, api, o); err != nil || n != 0 {
		t.Errorf("a second Clean = %d, %v", n, err)
	}
	// A daemon that doesn't answer is an error, and not a clean start.
	d.Kill()
	if _, err := Clean(ctx, api, o); err == nil {
		t.Error("Clean said nothing of a daemon that is away")
	}
}

// awman gives each agent time to stop. All are told to stop before any is
// waited for, so that many of them take no longer than one.
func TestCleanStopsAllAtOnce(t *testing.T) {
	const each, n = 300 * time.Millisecond, 6
	d := daemontest.Start(t)
	d.MaxJobs(n)
	d.SlowCancel(each)
	api := d.Client()
	ctx := t.Context()
	started := make(chan struct{}, n)
	d.Agent(func(ctx context.Context, _ *daemontest.Run) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	for i := range n {
		key := fmt.Sprint("s", i)
		s, err := api.CreateSession(ctx, key, daemon.NewSession{
			Repo: "https://example.com/a/b", Branch: "b-" + key, Labels: map[string]string{LabelThread: "thread-" + key},
		})
		if err != nil {
			t.Fatal(err)
		}
		for {
			got, err := api.Session(ctx, s.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Setup == daemon.SetupReady {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if _, err := api.Submit(ctx, key, daemon.NewCommand{Session: s.ID, Agent: "claude", Prompt: key, Profile: "p-" + key}); err != nil {
			t.Fatal(err)
		}
	}
	for range n {
		<-started
	}
	began := time.Now()
	got, err := Clean(ctx, api, Options{Poll: 2 * time.Millisecond})
	if err != nil || got != n {
		t.Fatalf("Clean = %d, %v, want %d commands stopped", got, err, n)
	}
	if took := time.Since(began); took > n*each/2 {
		t.Errorf("Clean took %v for %d commands that each take %v to stop", took, n, each)
	}
	if alive := d.Alive(); len(alive) != 0 {
		t.Errorf("alive after the clean-up: %v", alive)
	}
}

// awman can be away when the runner exits, or be another one in the middle of it.
// The runner goes on asking until nothing of its threads runs, and says so if it has
// to give up.
func TestFinish(t *testing.T) {
	d := daemontest.Start(t)
	api, ctx := d.Client(), t.Context()
	started := make(chan struct{}, 8)
	d.Agent(func(ctx context.Context, _ *daemontest.Run) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	submit := func(key string, labels map[string]string) string {
		t.Helper()
		s, err := api.CreateSession(ctx, key, daemon.NewSession{Repo: "https://example.com/a/b", Branch: "b-" + key, Labels: labels})
		if err != nil {
			t.Fatal(err)
		}
		c, err := api.Submit(ctx, key, daemon.NewCommand{Session: s.ID, Agent: "claude", Prompt: key, Profile: "p-" + key})
		if err != nil {
			t.Fatal(err)
		}
		<-started
		return c.ID
	}
	log := &logbook{}
	o := Options{Poll: 2 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(log, nil))}
	finish := func(limit time.Duration) error {
		ctx, done := context.WithTimeout(ctx, limit)
		defer done()
		return Finish(ctx, api, o)
	}
	ours := map[string]string{LabelThread: "thread-1"}

	// Nothing to do.
	foreign := submit("foreign", map[string]string{"other/owner": "someone"})
	if err := finish(time.Minute); err != nil || log.String() != "" {
		t.Errorf("Finish = %v with nothing of the runner's, and the log says %s", err, log)
	}

	// awman is slow.
	d.SlowCancel(300 * time.Millisecond)
	a, b := submit("a", ours), submit("b", ours)
	if err := finish(time.Minute); err != nil {
		t.Errorf("Finish = %v", err)
	}
	if alive := d.Alive(); len(alive) != 1 || alive[0] != foreign {
		t.Errorf("alive after %s and %s were stopped: %v, want only %s", a, b, alive, foreign)
	}

	// awman is slower than the runner may wait.
	submit("c", ours)
	if err := finish(50 * time.Millisecond); err == nil || !strings.Contains(err.Error(), "awman did not end 1 commands in time") {
		t.Errorf("Finish = %v", err)
	}
	if err := finish(time.Minute); err != nil {
		t.Errorf("Finish = %v", err)
	}

	// awman is away, and comes back with a command.
	d.SlowCancel(0)
	submit("d", ours)
	d.Kill()
	if err := finish(50 * time.Millisecond); err == nil || !strings.Contains(err.Error(), "awman did not say what still runs") {
		t.Errorf("Finish = %v", err)
	}
	back := time.AfterFunc(50*time.Millisecond, d.Restart)
	defer back.Stop()
	if err := finish(time.Minute); err != nil {
		t.Errorf("Finish = %v", err)
	}
	for _, s := range d.Sessions() {
		if s.Labels[LabelThread] == "" {
			continue
		}
		if left, err := api.Unfinished(ctx, s.ID); err != nil || len(left) > 0 {
			t.Errorf("%+v still runs, %v", left, err)
		}
	}
}
