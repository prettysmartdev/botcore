package runner

import (
	"context"
	"fmt"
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
