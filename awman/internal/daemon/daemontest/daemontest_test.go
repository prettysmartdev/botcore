package daemontest

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// wait polls until something is so.
func wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("waited too long for: %s", what)
		}
	}
}

func newSession(t *testing.T, c daemon.API) string {
	t.Helper()
	s, err := c.CreateSession(t.Context(), newID("key"), daemon.NewSession{
		Repo: "https://example.com/app.git", Branch: "b", Push: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s.ID
}

// submit runs a prompt with a profile, unless profile is empty.
func submit(t *testing.T, c daemon.API, session, profile, prompt string) string {
	t.Helper()
	var cmd daemon.Command
	key := newID("key")
	wait(t, "awman to take a command", func() bool {
		var err error
		cmd, err = c.Submit(t.Context(), key, daemon.NewCommand{
			Session: session, Agent: "claude", Profile: profile, Prompt: prompt,
		})
		return answered(t, err)
	})
	return cmd.ID
}

// answered is false if nobody answered, as while the stand-in is being started again. Any
// other error ends the test.
func answered(t *testing.T, err error) bool {
	t.Helper()
	if err != nil && (daemon.Code(err) != "" || t.Context().Err() != nil) {
		t.Fatal(err)
	}
	return err == nil
}

func ended(t *testing.T, c daemon.API, id string) daemon.Command {
	t.Helper()
	var cmd daemon.Command
	wait(t, "the end of a command", func() bool {
		var err error
		cmd, err = c.Command(t.Context(), id)
		return answered(t, err) && cmd.Ended()
	})
	return cmd
}

// hold plays an agent that runs until the sandbox goes or release is closed.
func hold(release chan struct{}) Agent {
	return func(ctx context.Context, _ *Run) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	}
}

// A prompt whose agent ran when the daemon died is never run again by itself. Its
// sandbox goes on while the daemon is dead, and the next command waits until awman has
// stopped it.
func TestRestartLosesARun(t *testing.T) {
	for _, profile := range []string{"p", ""} {
		t.Run("profile "+profile, func(t *testing.T) {
			d := Start(t)
			c := d.Client()
			dead, back := make(chan struct{}), make(chan struct{})
			var acted, late atomic.Int32
			d.Agent(func(ctx context.Context, r *Run) error {
				if r.Prompt != "long" {
					if n := len(d.Alive()); n != 1 {
						t.Errorf("%d sandboxes run in one session", n)
					}
					return nil
				}
				<-dead
				if err := r.Do(func() { acted.Add(1) }); err != nil {
					return err
				}
				close(back)
				<-ctx.Done()
				if r.Do(func() { late.Add(1) }) != ErrGone {
					t.Error("the old sandbox still acts")
				}
				return ctx.Err()
			})
			s := newSession(t, c)
			long := submit(t, c, s, profile, "long")
			queued := submit(t, c, s, profile, "queued")
			wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })

			d.SlowKill(30 * time.Millisecond)
			d.Kill()
			if _, err := c.Command(t.Context(), long); err == nil || daemon.Code(err) != "" {
				t.Fatalf("a dead daemon answered: %v", err)
			}
			close(dead)
			<-back
			d.Restart()

			got := ended(t, c, long)
			if got.Status != daemon.Failed || got.Attempt != 1 || got.Result.FailureCode != daemon.ExecutionLost || got.Result.Conversation != "" {
				t.Fatalf("the lost command is %+v, %+v", got, got.Result)
			}
			if q := ended(t, c, queued); q.Status != daemon.Done {
				t.Fatalf("the queued one: %+v", q.Result)
			}
			if d.Starts("long") != 1 || d.Starts("queued") != 1 || acted.Load() != 1 || late.Load() != 0 {
				t.Fatalf("started long %d times and queued %d times", d.Starts("long"), d.Starts("queued"))
			}
		})
	}
}

// A prompt that awman had taken from its queue ends in the same way before its
// sandbox starts.
func TestRestartBeforeTheSandbox(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.HoldLaunch(true)
	id := submit(t, c, newSession(t, c), "p", "x")
	wait(t, "the command to run", func() bool { return d.Commands()[0].Status == daemon.Running })
	d.Kill()
	d.HoldLaunch(false)
	d.Restart()
	if got := ended(t, c, id); got.Result.FailureCode != daemon.ExecutionLost || d.Starts("x") != 0 {
		t.Fatalf("got %+v after %d starts", got.Result, d.Starts("x"))
	}
}

// awman can die after it noted that an agent ended well, and before it pushed the work.
// It calls the command done then, and says nothing of a push.
func TestRestartBeforeThePush(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.BeforePush(func(string) { d.Restart() })
	d.Agent(func(_ context.Context, r *Run) error {
		r.Conversation("conversation-1")
		r.Commit("c0ffee42")
		return nil
	})
	s := newSession(t, c)
	got := ended(t, c, submit(t, c, s, "p", "x"))
	if got.Status != daemon.Done || got.Result.PushTried || got.Result.Pushed || got.Result.Commit != "" || got.Result.Conversation != "conversation-1" {
		t.Errorf("got %+v, %+v", got, got.Result)
	}
	// One without a record of its run is lost, whatever its agent had done.
	got = ended(t, c, submit(t, c, s, "", "y"))
	if got.Status != daemon.Failed || got.Result.FailureCode != daemon.ExecutionLost {
		t.Errorf("got %+v, %+v", got, got.Result)
	}
	d.BeforePush(nil)
	got = ended(t, c, submit(t, c, s, "p", "z"))
	if got.Status != daemon.Done || !got.Result.Pushed {
		t.Errorf("got %+v, %+v", got, got.Result)
	}
}

// It runs again only if the caller asked for that.
func TestRestartRunsAgain(t *testing.T) {
	d := Start(t)
	c := d.Client()
	var first atomic.Pointer[Run]
	d.Agent(func(ctx context.Context, r *Run) error {
		if r.Attempt == 1 {
			first.Store(r)
			<-ctx.Done()
		}
		return nil
	})
	status, out := ask(t, d, "POST", "/worker/commands", "", map[string]any{
		"session_id": newSession(t, c), "subcommand": "exec prompt", "args": []string{"--agent=claude", "--", "x"}, "on_restart": "rerun",
	})
	if status != 202 {
		t.Fatalf("%d, %v", status, out)
	}
	wait(t, "the agent", func() bool { return first.Load() != nil })
	d.Restart()
	got := ended(t, c, out["id"].(string))
	if got.Status != daemon.Done || got.Attempt != 2 || d.Starts("x") != 2 {
		t.Fatalf("got %+v after %d starts", got, d.Starts("x"))
	}
	if r := first.Load(); r.Alive() || r.Do(func() { t.Error("acted") }) != ErrGone {
		t.Error("the old sandbox still acts")
	}
}

func TestRestartDuringSetup(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.Setup(func(ctx context.Context, _ Session) error { <-ctx.Done(); return ctx.Err() })
	id := newSession(t, c)
	d.Restart()
	s, err := c.Session(t.Context(), id)
	if err != nil || s.Setup != daemon.SetupFailed || !s.Closing || s.SetupError == "" {
		t.Fatalf("got %+v, %v", s, err)
	}
}

func TestCancel(t *testing.T) {
	for _, tc := range []struct {
		name    string
		set     func(d *Daemon)
		sandbox string
		alive   int
	}{
		{"at once", func(*Daemon) {}, daemon.SandboxGone, 0},
		{"slow", func(d *Daemon) { d.SlowCancel(50 * time.Millisecond) }, daemon.SandboxGone, 0},
		{"left", func(d *Daemon) { d.LeaveSandbox(true) }, daemon.SandboxLeft, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := Start(t)
			c := d.Client()
			d.Agent(hold(nil))
			tc.set(d)
			s := newSession(t, c)
			running, queued := submit(t, c, s, "p", "x"), submit(t, c, s, "p", "y")
			wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
			for _, id := range []string{queued, running, running} {
				if err := c.Cancel(t.Context(), id); err != nil {
					t.Fatal(err)
				}
			}
			got := ended(t, c, running)
			if got.Status != daemon.Cancelled || got.Result.Sandbox != tc.sandbox || got.Result.Conversation == "" {
				t.Errorf("the running one: %+v, %+v", got, got.Result)
			}
			if n := len(d.Alive()); n != tc.alive {
				t.Errorf("%d sandboxes are alive", n)
			}
			if got := ended(t, c, queued); got.Status != daemon.Cancelled || got.Result.Sandbox != daemon.SandboxLeft || d.Starts("y") != 0 {
				t.Errorf("the queued one: %+v, %+v", got, got.Result)
			}
		})
	}
}

// If the daemon dies while it cancels, the command counts as cancelled, and awman
// stops the sandbox when it is back.
func TestRestartDuringCancel(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.Agent(hold(nil))
	d.SlowCancel(time.Hour)
	id := submit(t, c, newSession(t, c), "p", "x")
	wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
	if err := c.Cancel(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	d.Restart()
	if got := ended(t, c, id); got.Status != daemon.Cancelled || got.Result.Sandbox != daemon.SandboxLeft || len(d.Alive()) != 0 {
		t.Fatalf("got %+v, %+v", got, got.Result)
	}
}

func TestKillSandbox(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.Agent(hold(nil))
	id := submit(t, c, newSession(t, c), "p", "x")
	wait(t, "the agent", func() bool { return d.KillSandbox(id) })
	if got := ended(t, c, id); got.Status != daemon.Failed || got.Result.FailureCode != "agent_turn_failed" || got.Result.Sandbox != daemon.SandboxGone {
		t.Fatalf("got %+v, %+v", got, got.Result)
	}
	if d.KillSandbox(id) {
		t.Error("killed it twice")
	}
}

// One command runs per session, in order, and no more than the limit in all.
func TestQueue(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.MaxJobs(2)
	var mu sync.Mutex
	running, most := map[string]int{}, 0
	order := map[string][]string{}
	d.Agent(func(_ context.Context, r *Run) error {
		mu.Lock()
		running[r.Session]++
		n := 0
		for _, v := range running {
			n += v
		}
		most = max(most, n)
		if running[r.Session] > 1 {
			t.Error("two commands run in one session")
		}
		order[r.Session] = append(order[r.Session], r.Prompt)
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		running[r.Session]--
		mu.Unlock()
		return nil
	})
	var ids, sessions []string
	for range 3 {
		s := newSession(t, c)
		sessions = append(sessions, s)
		for i := range 3 {
			ids = append(ids, submit(t, c, s, "p", strconv.Itoa(i)))
		}
	}
	for _, id := range ids {
		ended(t, c, id)
	}
	mu.Lock()
	defer mu.Unlock()
	if most != 2 {
		t.Errorf("%d ran at once", most)
	}
	for _, s := range sessions {
		if !slices.Equal(order[s], []string{"0", "1", "2"}) {
			t.Errorf("order %v", order[s])
		}
	}
}

// An agent can use several tools at the same time, and the loss of the daemon
// doesn't stop them.
func TestParallelActions(t *testing.T) {
	d := Start(t)
	c := d.Client()
	killed := make(chan struct{})
	var acted atomic.Int32
	d.Agent(func(_ context.Context, r *Run) error {
		var all sync.WaitGroup
		errs := make([]error, 8)
		for i := range errs {
			all.Go(func() {
				r.Activity(daemon.ActivityToolUse, strconv.Itoa(i))
				<-killed
				errs[i] = r.Do(func() { acted.Add(1) })
				r.Activity(daemon.ActivityToolResult, strconv.Itoa(i))
			})
		}
		all.Wait()
		return errors.Join(errs...)
	})
	submit(t, c, newSession(t, c), "p", "x")
	wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
	d.Kill()
	close(killed)
	wait(t, "the end of the sandbox", func() bool { return len(d.Alive()) == 0 })
	if acted.Load() != 8 {
		t.Errorf("%d actions happened", acted.Load())
	}
}

// Events that nobody has read go with the daemon.
func TestLateEvents(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.LateEvents(true)
	release := make(chan struct{})
	d.Agent(func(_ context.Context, r *Run) error {
		r.Output("one")
		<-release
		return nil
	})
	s := newSession(t, c)
	read := func(ctx context.Context, id string) (kinds []string) {
		for e, err := range c.Events(ctx, id, "") {
			if err == nil {
				kinds = append(kinds, e.Kind)
			}
		}
		return kinds
	}
	lost := submit(t, c, s, "p", "x")
	wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if got := read(ctx, lost); len(got) != 0 {
		t.Errorf("while it runs: %v", got)
	}
	d.Restart()
	close(release)
	if got := read(t.Context(), lost); !slices.Equal(got, []string{daemon.EventDone}) {
		t.Errorf("after the restart: %v", got)
	}
	if got := read(t.Context(), submit(t, c, s, "other", "x")); !slices.Equal(got, []string{daemon.EventOutput, daemon.EventConversation, daemon.EventDone}) {
		t.Errorf("one that ended: %v", got)
	}
}

func TestLoseAnswers(t *testing.T) {
	d := Start(t)
	c := d.Client()
	s := newSession(t, c)
	n := daemon.NewCommand{Session: s, Agent: "claude", Profile: "p", Prompt: "x"}
	// One for the client and one for what net/http may repeat.
	d.LoseAnswers(2)
	for try := 0; ; try++ {
		_, err := c.Submit(t.Context(), "k", n)
		if err == nil {
			break
		}
		if try == 2 {
			t.Fatal(err)
		}
	}
	if got := d.Commands(); len(got) != 1 {
		t.Errorf("%d commands from one key", len(got))
	}
}

func TestResumeNeedsAKnownConversation(t *testing.T) {
	d := Start(t)
	c := d.Client()
	d.Agent(func(_ context.Context, r *Run) error {
		if r.Resume == "" {
			r.Conversation("c1")
		}
		return nil
	})
	s := newSession(t, c)
	run := func(session, resume string) *daemon.Result {
		cmd, err := c.Submit(t.Context(), newID("key"), daemon.NewCommand{Session: session, Agent: "claude", Profile: "p", Prompt: "x", Resume: resume})
		if err != nil {
			t.Fatal(err)
		}
		return ended(t, c, cmd.ID).Result
	}
	if r := run(s, "c1"); r.FailureCode != "native_session_not_found" {
		t.Errorf("before it exists: %+v", r)
	}
	if r := run(s, ""); r.Conversation != "c1" {
		t.Errorf("the first: %+v", r)
	}
	if r := run(s, "c1"); r.Conversation != "c1" || r.FailureCode != "" {
		t.Errorf("the second: %+v", r)
	}
	// Profiles belong to a clone, so another session doesn't have it.
	if r := run(newSession(t, c), "c1"); r.FailureCode != "native_session_not_found" {
		t.Errorf("in another session: %+v", r)
	}
}

func TestClose(t *testing.T) {
	d := Start(t)
	c := d.Client()
	release := make(chan struct{})
	d.Agent(hold(release))
	s := newSession(t, c)
	running, queued := submit(t, c, s, "p", "x"), submit(t, c, s, "p", "y")
	wait(t, "the agent", func() bool { return len(d.Alive()) == 1 })
	if err := c.CloseSession(t.Context(), s, daemon.NoLease); err != nil {
		t.Fatal(err)
	}
	if got := d.Sessions()[0].Status; got != closing {
		t.Errorf("the session is %s", got)
	}
	_, err := c.Submit(t.Context(), "late", daemon.NewCommand{Session: s, Agent: "claude", Prompt: "z"})
	if daemon.Code(err) != "session_closing" {
		t.Errorf("a late command: %v", err)
	}
	close(release)
	if got := ended(t, c, running).Status; got != daemon.Done {
		t.Errorf("the running one is %s", got)
	}
	if got := ended(t, c, queued).Status; got != daemon.Cancelled {
		t.Errorf("the queued one is %s", got)
	}
	wait(t, "the close", func() bool { return d.Sessions()[0].Status == closed })
}

func TestParse(t *testing.T) {
	good := options{agent: "a", model: "-m", profile: "p", resume: "r", automation: "require_full", prompt: "--unknown"}
	for _, tc := range []struct {
		name string
		args []string
		want options
		bad  bool
	}{
		{"joined", []string{"--agent=a", "--model=-m", "--settings-profile=p", "--automation=require_full", "--agent-session=r", "--", "--unknown"}, good, false},
		{"apart", []string{"--agent", "a", "x"}, options{agent: "a", prompt: "x"}, false},
		{"bare automation", []string{"--settings-profile=p", "--automation", "--", "x"}, options{profile: "p", automation: "auto", prompt: "x"}, false},
		{"an open prompt with a dash", []string{"--agent=a", "--yolo"}, options{}, true},
		{"automation without a profile", []string{"--automation", "--", "x"}, options{}, true},
		{"a prompt that is an option", []string{"--", "--yolo"}, options{}, true},
		{"a prompt that begins as one", []string{"--", "--model=x and more"}, options{}, true},
		{"no prompt", []string{"--agent=a"}, options{}, true},
		{"two prompts", []string{"--", "x", "y"}, options{}, true},
		{"no value", []string{"--agent"}, options{}, true},
		{"yolo", []string{"--yolo", "--", "x"}, options{yolo: true, prompt: "x"}, false},
		{"overlays", []string{"--overlay=env(A)", "--overlay", "env(B)", "--", "x"}, options{overlays: "A B ", prompt: "x"}, false},
		{"an overlay of another kind", []string{"--overlay=ssh()", "--", "x"}, options{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parse(tc.args)
			if (err != nil) != tc.bad || !tc.bad && got != tc.want {
				t.Errorf("got %+v, %v", got, err)
			}
		})
	}
}

func TestInspection(t *testing.T) {
	d := Start(t)
	c := d.Client()
	labels := map[string]string{"botcore/turn": "1"}
	id := newSession(t, c)
	if _, err := c.Submit(t.Context(), "k", daemon.NewCommand{
		Session: id, Agent: "claude", Model: "m", Profile: "p", Prompt: "x", Labels: labels, Traceparent: "tp",
	}); err != nil {
		t.Fatal(err)
	}
	got := d.Commands()[0]
	if got.Agent != "claude" || got.Model != "m" || got.Profile != "p" || got.Prompt != "x" || got.Key != "k" ||
		got.Header.Get("Traceparent") != "tp" || !maps.Equal(got.Labels, labels) || got.Args[len(got.Args)-2] != "--" {
		t.Errorf("got %+v", got)
	}
	if s := d.Sessions()[0]; s.ID != id || s.Branch != "b" || !s.Push || s.Status != active {
		t.Errorf("got %+v", s)
	}
}
