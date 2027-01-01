package runner

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/sdk/runtime/runtimetest"
)

// slowly makes every clone wait for the channel.
func (f *fixture) slowly(ready <-chan struct{}) {
	f.d.Setup(func(ctx context.Context, _ daemontest.Session) error {
		select {
		case <-ready:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}

func (f *fixture) untilCloning() {
	f.t.Helper()
	f.until("a clone to begin", func() bool { return len(f.d.Sessions()) == 1 })
}

// untilSecondClone waits until the runner has found the first clone unready and asked
// for its own. Only then may the clones get ready: one that is ready when the runner
// looks is taken as it is, which is right, and not what these tests are about.
func (f *fixture) untilSecondClone() {
	f.t.Helper()
	f.until("a second clone to begin", func() bool { return len(f.d.Sessions()) == 2 })
}

func TestOpenWaitsForTheClone(t *testing.T) {
	f := start(t, setup{})
	ready := make(chan struct{})
	f.slowly(ready)
	turn := f.Submit("one")
	f.untilCloning()
	if n := len(f.d.Commands()); n != 0 {
		t.Errorf("%d commands before the clone was ready", n)
	}
	f.wantTypes(turn)
	close(ready)
	f.end(turn, runtimetest.Done)
	f.wantSessions(1)
	f.wantStarts("one", 1)
}

func TestCloneFails(t *testing.T) {
	const secret = "fatal: could not read from /srv/clones/9"
	f := start(t, setup{})
	f.secrets = []string{secret, "/srv/clones"}
	f.d.Setup(func(context.Context, daemontest.Session) error { return errors.New(secret) })
	f.fails("one", "could not clone the repository")
	for _, s := range f.wantSessions(2) {
		if s.Status != "closed" {
			t.Errorf("a failed session is %s", s.Status)
		}
	}
	f.d.Setup(nil)
	f.must("two")
	if s := f.wantSessions(3)[2]; s.Status != "active" || s.ID != f.commandOf("two").Session {
		t.Errorf("the later turn didn't get the new session %+v", s)
	}
	f.wantStarts("one", 0)
}

// One bad clone is tried again before the turn fails: nothing has run yet.
func TestCloneFailsOnce(t *testing.T) {
	f := start(t, setup{})
	first := make(chan struct{}, 1)
	first <- struct{}{}
	f.d.Setup(func(context.Context, daemontest.Session) error {
		select {
		case <-first:
			return errors.New("the network blinked")
		default:
			return nil
		}
	})
	f.must("one")
	if s := f.wantSessions(2); s[0].Status != "closed" || s[1].Status != "active" {
		t.Errorf("the sessions are %+v", s)
	}
}

// A turn that is cancelled while awman clones ends at once, and gives its lease up.
// awman stops the clone then, so the next turn has another one made.
func TestCancelDuringTheClone(t *testing.T) {
	f := start(t, setup{})
	ready := make(chan struct{})
	f.slowly(ready)
	turn := f.Submit("one")
	f.untilCloning()
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled) // while the clone still isn't ready
	next := f.Submit("two")
	f.untilSecondClone()
	close(ready)
	f.end(next, runtimetest.Done)
	f.wantSecondClone("two")
	f.wantStarts("one", 0)
	f.wantStarts("two", 1)
}

// wantSecondClone checks that awman stopped the first clone, and that the prompt ran
// in the second one.
func (f *fixture) wantSecondClone(prompt string) {
	f.t.Helper()
	if s := f.wantSessions(2); s[0].Status != "closed" || s[1].Status != "active" || f.commandOf(prompt).Session != s[1].ID {
		f.t.Errorf("the sessions are %+v", s)
	}
}

// A turn that waits for its clone hasn't begun, so another runner takes it, with a
// clone of its own.
func TestStopDuringTheClone(t *testing.T) {
	f := start(t, setup{})
	ready := make(chan struct{})
	f.slowly(ready)
	turn := f.Submit("one")
	f.untilCloning()
	f.Stop()
	f.fresh()
	f.untilSecondClone()
	close(ready)
	f.end(turn, runtimetest.Done)
	f.wantSecondClone("one")
	f.wantStarts("one", 1)
}

func TestTwoSessionsForOneThread(t *testing.T) {
	f := start(t, setup{})
	c := f.d.Client()
	for _, key := range []string{"a", "b"} {
		if _, err := c.CreateSession(t.Context(), key, daemon.NewSession{
			Repo: testRepo, Branch: "b", Push: true, Labels: map[string]string{LabelThread: string(f.ID())},
		}); err != nil {
			t.Fatal(err)
		}
	}
	f.fails("one", "awman has 2 sessions for this thread")
	for _, s := range f.wantSessions(2) {
		if s.Status != "active" {
			t.Errorf("a session is %s now", s.Status)
		}
	}
	if n := len(f.d.Commands()); n != 0 {
		t.Errorf("%d commands were submitted", n)
	}
}

func TestDeleteWithoutASession(t *testing.T) {
	f := start(t, setup{})
	f.Delete()
	f.wantSessions(0)
}

func TestDeleteWhileATurnRuns(t *testing.T) {
	f := start(t, setup{})
	f.holds("one", nil)
	f.Submit("one")
	f.untilDone("one/first")
	f.Delete()
	f.wantNothingAlive()
	if s := f.wantSessions(1)[0]; s.Status != "closed" {
		t.Errorf("the session is %s", s.Status)
	}
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the command is %s", c.Status)
	}
	f.want(t, "one/first")
}

// What a crashed runner left is cancelled before the session is closed. awman
// alone would let it finish.
func TestDeleteAfterACrash(t *testing.T) {
	f, p := startCrashable(t)
	f.holds("one", nil)
	f.Submit("one")
	f.untilDone("one/first")
	f.crash(p)
	if len(f.d.Alive()) != 1 {
		t.Fatal("the crash left nothing running, so this test shows nothing")
	}
	f.fresh()
	f.Delete()
	f.wantNothingAlive()
	if c := f.commandOf("one"); c.Status != daemon.Cancelled {
		t.Errorf("the command is %s", c.Status)
	}
	if s := f.wantSessions(1)[0]; s.Status != "closed" {
		t.Errorf("the session is %s", s.Status)
	}

	// botcore can ask twice.
	r := New(f.cfg, f.d.Client(), f.o)
	for range 2 {
		if err := r.Deleted(t.Context(), runtime.Thread{ID: f.ID()}); err != nil {
			t.Error(err)
		}
	}
	f.want(t, "one/first")
}

// A turn was pushed, and its end was not stored before the clone was lost.
// The thread's refs then still say to start from the base, and awman refuses
// that because the branch is on the remote. The clone goes on from the branch.
func TestBranchIsOnTheRemoteAlready(t *testing.T) {
	var bases []string
	var mu sync.Mutex
	f := start(t, setup{refs: map[string]string{RefBase: "main"}})
	f.d.Setup(func(_ context.Context, s daemontest.Session) error {
		mu.Lock()
		defer mu.Unlock()
		bases = append(bases, s.Base)
		if s.Base != "" {
			return errors.New("branch 'botcore/thread-1' already exists on origin; omit base_ref to continue it")
		}
		return nil
	})
	turn := f.must("one")
	f.wantNoLeak(turn, f.end(turn, runtimetest.Done))
	mu.Lock()
	defer mu.Unlock()
	if len(bases) != 2 || bases[0] != "main" || bases[1] != "" {
		t.Errorf("the clones were asked for with the bases %q, want main and then none", bases)
	}
}

// Released awman can refuse the first import while another session prepares the
// same image. Nothing started in that failed session; the turn must keep its
// single command after the image becomes available.
func TestConcurrentImagePreparationBeforeTheCommand(t *testing.T) {
	f := start(t, setup{})
	var mu sync.Mutex
	attempts := 0
	f.d.Setup(func(context.Context, daemontest.Session) error {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		if attempts <= 3 {
			return &daemontest.Failure{Stage: daemon.StageReady, Message: "Agent image: the builtin runtime is unavailable: builtin runtime is busy: another awman process held image-" + strings.Repeat("a", 64) + ".lock for 0s; retry shortly"}
		}
		return nil
	})
	turn := f.must("one")
	sessions := f.wantSessions(4)
	for i, s := range sessions {
		want := "closed"
		if i == 3 {
			want = "active"
		}
		if s.Status != want {
			t.Errorf("session %d is %s, want %s", i, s.Status, want)
		}
	}
	f.wantStarts("one", 1)
	f.wantNoLeak(turn, f.end(turn, runtimetest.Done))
}

// Without the agent's image a second clone would fail like the first, so there is
// none. The thread learns the rule that the image's name follows, and the operator
// the name.
func TestNoImage(t *testing.T) {
	const image = "awman-app-claude:latest"
	for name, tc := range map[string]struct{ stage, code, message, want string }{
		"missing":       {"ready", "", "Agent image: image 'registry.example.com/" + image + "' was not found in registry registry.example.com", "awman could not get the agent's image (stage ready of the session's setup)"},
		"refused login": {"ready", "", "Image source: registry registry.example.com denied access to " + image + " with the credentials from login", "runtime.builtin.imageSource"},
		"with a code":   {"ready", "image_preparation_failed", "Import image: claude: " + image, "awman could not get the agent's image (image_preparation_failed)"},
		"no microVMs":   {"ready", "", "can't open /dev/kvm for " + image, "could not get ready to run the agent (stage ready of the session's setup)"},
		"base image":    {"ready", "", "Base image: the base image of " + image + " could not be built", "could not get ready to run the agent"},
		"too slow":      {"ready_timeout", "", "ReadyEngine exceeded the 600s setup deadline: " + image, "could not get ready to run the agent (stage ready_timeout of the session's setup)"},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, setup{})
			f.secrets = []string{image, "awman-app"}
			f.d.Setup(func(context.Context, daemontest.Session) error {
				return &daemontest.Failure{Stage: tc.stage, Code: tc.code, Message: tc.message}
			})
			f.fails("one", tc.want)
			if s := f.wantSessions(1); s[0].Status != "closed" {
				t.Errorf("the failed session is %s", s[0].Status)
			}
			if log := f.log.String(); !strings.Contains(log, image) || !strings.Contains(log, "awman-app-<the agent in awman's agents.default>") {
				t.Error("the runner's log does not name the image")
			}
			// Once the image is there, the thread goes on.
			f.d.Setup(nil)
			f.must("two")
			f.wantStarts("one", 0)
		})
	}
}

// The image of an agent that isn't awman's default is only looked for when its
// command starts.
func TestNoImageForTheCommand(t *testing.T) {
	const image = "awman-app-claude:latest"
	for code, stage := range map[string]string{"image_preparation_failed": "setup", "internal": "setup"} {
		t.Run(code, func(t *testing.T) {
			f := start(t, setup{})
			f.secrets = []string{image}
			f.agent("one", func(context.Context, *daemontest.Run) error {
				return &daemontest.Failure{Stage: stage, Code: code, Message: "image '" + image + "' has not been imported"}
			})
			turn := f.fails("one", "awman could not get the agent's image ("+code+")")
			if got := find[Stop](f, turn, EventStop); got.Error != code {
				t.Errorf("the turn stops as %+v", got)
			}
			if !strings.Contains(f.log.String(), image) {
				t.Error("the runner's log does not name the image")
			}
			f.must("two")
			f.wantStarts("one", 1)
			f.wantSessions(1)
		})
	}
}

func TestImageName(t *testing.T) {
	for repo, want := range map[string]string{
		"https://example.com/acme/app.git":  "awman-app-claude",
		"https://example.com/acme/My App/":  "awman-my-app-claude",
		"git@example.com:tools":             "awman-tools-claude",
		"ssh://git@example.com/acme/a.b_c/": "awman-a.b_c-claude",
	} {
		if got := imageName(repo, "claude"); got != want {
			t.Errorf("the image of %s is %q, want %q", repo, got, want)
		}
	}
}

func TestImagePreparationBusyKeepsTheDaemonWaitBound(t *testing.T) {
	f := start(t, setup{o: Options{DaemonWait: 20 * time.Millisecond}})
	f.d.Setup(func(context.Context, daemontest.Session) error {
		return &daemontest.Failure{Stage: daemon.StageReady, Message: "Agent image: the builtin runtime is unavailable: builtin runtime is busy: another awman process held image-" + strings.Repeat("a", 64) + ".lock for 0s; retry shortly"}
	})
	f.fails("one", "awman could not get the agent's image")
	sessions := f.d.Sessions()
	if len(sessions) < 2 {
		t.Fatal("a temporary import was treated as a permanent refusal")
	}
	for _, s := range sessions {
		if s.Status != "closed" {
			t.Errorf("failed session is %s", s.Status)
		}
	}
	f.wantStarts("one", 0)
}

func TestOnlyThePreCommandImageLockIsTemporary(t *testing.T) {
	message := "Agent image: the builtin runtime is unavailable: builtin runtime is busy: another awman process held image-" + strings.Repeat("a", 64) + ".lock for 0s; retry shortly"
	for name, f := range map[string]*setupFailed{
		"ready":               {stage: daemon.StageReady, why: message},
		"command stage":       {stage: daemon.StageSetup, why: message},
		"deadline":            {stage: daemon.StageReadyTimeout, why: message},
		"typed image failure": {stage: daemon.StageReady, code: "image_preparation_failed", why: message},
		"missing":             {stage: daemon.StageReady, why: "Agent image: image was not found"},
		"denied":              {stage: daemon.StageReady, why: "Image source: registry denied access"},
		"other lock":          {stage: daemon.StageReady, why: strings.Replace(message, "held image-", "held profile-", 1)},
		"invalid digest":      {stage: daemon.StageReady, why: strings.Replace(message, strings.Repeat("a", 64), "private/path", 1)},
		"invalid duration":    {stage: daemon.StageReady, why: strings.Replace(message, "0s", "later", 1)},
	} {
		if got := errors.Is(f, errImageBusy); got != (name == "ready") {
			t.Errorf("%s: temporary=%v", name, got)
		}
	}
}

func TestCancelWhileTheImageIsBeingPrepared(t *testing.T) {
	f := start(t, setup{})
	busy := make(chan struct{}, 1)
	f.d.Setup(func(context.Context, daemontest.Session) error {
		select {
		case busy <- struct{}{}:
		default:
		}
		return &daemontest.Failure{Stage: daemon.StageReady, Message: "Agent image: the builtin runtime is unavailable: builtin runtime is busy: another awman process held image-" + strings.Repeat("a", 64) + ".lock for 0s; retry shortly"}
	})
	turn := f.Submit("one")
	f.until("the competing image import", func() bool { return len(busy) > 0 })
	f.Cancel(turn)
	f.end(turn, runtimetest.Cancelled)
	f.wantStarts("one", 0)
	f.d.Setup(nil)
	f.must("two")
	f.wantStarts("two", 1)
}

type refusedSetupClose struct {
	daemon.API
	t *testing.T
}

func (r refusedSetupClose) CloseSession(_ context.Context, _ string, epoch uint64) error {
	if epoch == daemon.NoLease {
		r.t.Error("closing the failed image setup without its owner lease")
	}
	return &daemon.Error{Code: "denied", Message: "close refused"}
}

func TestBusyImageDoesNotCreateAgainBeforeConfirmedClose(t *testing.T) {
	f := start(t, setup{api: func(_ *fixture, p *process) { p.API = refusedSetupClose{p.API, t} }})
	f.d.Setup(func(context.Context, daemontest.Session) error {
		return &daemontest.Failure{Stage: daemon.StageReady, Message: "Agent image: the builtin runtime is unavailable: builtin runtime is busy: another awman process held image-" + strings.Repeat("a", 64) + ".lock for 0s; retry shortly"}
	})
	f.fails("one", "awman refused (denied)")
	f.wantSessions(1)
	f.wantStarts("one", 0)
}
