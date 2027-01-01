package example_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/testkit"
)

// devBotcore is a "botcore dev" of a project.
type devBotcore struct {
	*testkit.Process
	URL, Token string
}

func startDev(t *testing.T, project string, args ...string) *devBotcore {
	t.Helper()
	botcore, _ := binaries(t)
	cmd := exec.Command(botcore, append([]string{"dev"}, args...)...)
	cmd.Dir = project
	// The default is that of "botcore serve", and the tests that kill something would
	// wait for it.
	cmd.Env = append(os.Environ(), "BOTCORE_LEASE_TTL=4s")
	out := filepath.Join(t.TempDir(), "out")
	stdout := must(os.Create(out))(t)
	defer stdout.Close()
	cmd.Stdout = stdout
	d := &devBotcore{Process: startLogged(t, "botcore dev", cmd)}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	testkit.Until(ctx, t, "botcore dev to say where it is", func() bool {
		select {
		case <-d.Dead():
			t.Fatalf("botcore dev has ended:\n%s", d.Said())
		default:
		}
		for line := range strings.Lines(string(must(os.ReadFile(out))(t))) {
			line, whole := strings.CutSuffix(line, "\n")
			if v, ok := strings.CutPrefix(strings.TrimSpace(line), "BOTCORE_URL="); ok && whole {
				d.URL = v
			}
			if v, ok := strings.CutPrefix(strings.TrimSpace(line), "BOTCORE_TOKEN="); ok && whole {
				d.Token = v
			}
		}
		return d.URL != "" && d.Token != ""
	})
	return d
}

// startLogged starts a program that ends with the test at the latest, and shows
// what it said if the test fails.
func startLogged(t *testing.T, name string, cmd *exec.Cmd) *testkit.Process {
	t.Helper()
	log := filepath.Join(t.TempDir(), "log")
	p := must(testkit.Start(cmd, log))(t)
	t.Cleanup(func() {
		p.Kill()
		if t.Failed() {
			t.Log(name)
			testkit.ShowLog(t, log)
		}
	})
	return p
}

// The files that "botcore new" writes compile, and work with a "botcore dev" in the
// same directory. The modules are the ones of this repository, not released ones.
func TestStarter(t *testing.T) {
	botcore, _ := binaries(t)
	project := filepath.Join(t.TempDir(), "My App")
	if err := os.Mkdir(project, 0o755); err != nil {
		t.Fatal(err)
	}
	command := func(name string, args ...string) *exec.Cmd {
		c := exec.Command(name, args...)
		c.Dir = project
		c.Env = append(os.Environ(), "BOTCORE_URL=", "BOTCORE_TOKEN=")
		return c
	}
	if out, err := command(botcore, "new", "--lang", "go").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	repository := must(filepath.Abs(".."))(t)
	work := "go 1.26.0\n\nuse (\n\t.\n\t" + filepath.Join(repository, "proto") + "\n\t" + filepath.Join(repository, "sdk") + "\n)\n"
	if err := os.WriteFile(filepath.Join(project, "go.work"), []byte(work), 0o644); err != nil {
		t.Fatal(err)
	}
	starter := filepath.Join(t.TempDir(), "starter")
	for _, args := range [][]string{{"vet", "./..."}, {"build", "-o", starter, "./starter"}} {
		c := command("go", args...)
		c.Env = append(c.Env, "GOWORK="+filepath.Join(project, "go.work"))
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("go %q: %v\n%s", args, err, out)
		}
	}
	if out, err := command(starter, "runner").CombinedOutput(); err == nil || !strings.Contains(string(out), `"botcore dev"`) {
		t.Errorf("without a botcore: %v, %s", err, out)
	}

	d := startDev(t, project, "--no-tui")
	run := func(args ...string) *testkit.Process {
		t.Helper()
		return startLogged(t, "starter "+args[0], command(starter, args...))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	// The client comes first. The log says what is missing.
	asked := run("client", "good morning")
	testkit.Until(ctx, t, "the log to say that there is no runner", func() bool {
		return strings.Contains(d.Said(), "no runner that is connected here serves its runtime  runtime=echo")
	})
	runner := run("runner")
	if !asked.Wait(time.Minute) {
		t.Fatal("the client got no reply")
	}
	if asked.Code() != 0 || asked.Said() != "You said: good morning \n{\"status\":\"done\"}\n" {
		t.Errorf("the client says %q and ends with %d", asked.Said(), asked.Code())
	}

	// The usual day: the runner is killed in the middle of a reply and started again.
	long := strings.TrimSpace(strings.Repeat("word ", 60)) // three seconds
	asked = run("client", long)
	until := func(n int) time.Duration {
		t.Helper()
		began := time.Now()
		testkit.Until(ctx, t, fmt.Sprintf("start %d of a turn", n), func() bool { return strings.Count(d.Said(), "turn started") >= n })
		return time.Since(began)
	}
	until(2)
	runner.Kill()
	runner = run("runner")
	took := until(3)
	t.Logf("the new runner had the turn after %s", took)
	if took > 15*time.Second {
		t.Errorf("the new runner waited %s for the turn", took)
	}
	if !asked.Wait(time.Minute) {
		t.Fatal("the client got no reply after the restart")
	}
	if asked.Code() != 0 || !strings.HasSuffix(asked.Said(), "You said: "+long+" \n{\"status\":\"done\"}\n") {
		t.Errorf("after the restart, the client says %q and ends with %d", asked.Said(), asked.Code())
	}

	// It stops when it is asked to, also in the middle of a reply, and the next runner
	// goes on with that.
	long = strings.TrimSpace(strings.Repeat("word ", 300)) // fifteen seconds
	run("client", long)
	until(4)
	interrupt := func(limit time.Duration) {
		t.Helper()
		runner.Signal(syscall.SIGINT)
		if !runner.Wait(limit) {
			t.Fatalf("the runner goes on for %s after it was asked to stop", limit)
		}
		if runner.Code() != 0 {
			t.Errorf("the runner stops with %d", runner.Code())
		}
	}
	interrupt(10 * time.Second)
	runner = run("runner")
	t.Logf("after a clean stop, the next runner had the turn after %s", until(5))
	interrupt(time.Minute)
	for _, want := range []string{"turn started   echo  thread ", "turn done      echo  thread "} {
		if !strings.Contains(d.Said(), want) {
			t.Errorf("the log has no %q", want)
		}
	}

	// The other way round: botcore is gone first. The runner can't give its thread back then, and
	// tries for a while, but a second Ctrl-C ends it.
	runner = run("runner")
	if asked = run("client", "bye"); !asked.Wait(time.Minute) {
		t.Fatal("the client got no reply at the end")
	}
	d.Kill()
	runner.Signal(syscall.SIGINT)
	if !runner.Wait(time.Second) {
		runner.Signal(syscall.SIGINT)
		// It gives up by itself once the lease has run out, and then ends well.
		if !runner.Wait(5*time.Second) || runner.Code() == 0 {
			t.Error("the runner goes on after a second Ctrl-C")
		}
	}
}

// Killing both sides loses nothing: the turn goes on once the lease has run out.
func TestDevRestarts(t *testing.T) {
	project := t.TempDir()
	// One that no other botcore dev looks for. While this one is down, another test
	// could take it otherwise, and the runner and the client would go there.
	_, port, _ := strings.Cut(testkit.Reserve(t).String(), ":")
	d := startDev(t, project, "--no-tui", "--port", port)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	runs := make(chan string, 10)
	runner := func(name string, answer bool) (stop func()) {
		ctx, end := context.WithCancel(ctx)
		done := make(chan struct{})
		echo := runtime.Custom("echo", runtime.Capabilities{Replay: true}, func(ctx context.Context, turn runtime.Turn) error {
			_, err := turn.Step(ctx, "reply", runtime.Pure, func(ctx context.Context, step *runtime.Step) (any, error) {
				runs <- name
				if !answer {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return json.RawMessage(`"hello"`), nil
			})
			return err
		})
		go func() {
			defer close(done)
			_ = runtime.Run(ctx, runtime.Config{URL: d.URL, Token: d.Token, Runtimes: []runtime.Runtime{echo}})
		}()
		return func() { end(); <-done }
	}
	stopFirst := runner("first", false)
	c := client.New(client.Config{URL: d.URL, Token: d.Token})
	th := must(c.Create(ctx, client.NewThread{Scope: []string{"demo"}, Runtime: "echo"}))(t)
	sent := must(c.Submit(ctx, th, client.Input{Text: "hello"}))(t)
	if got := <-runs; got != "first" {
		t.Fatalf("the turn went to %q", got)
	}

	// As if the machine went down: nobody has time to clean up.
	url := d.URL
	d.Kill()
	stopFirst()
	d = startDev(t, project, "--no-tui", "--port", port)
	if d.URL != url {
		t.Fatalf("it was at %s and is at %s", url, d.URL)
	}
	began := time.Now()
	defer runner("second", true)()
	evs := must(waitEnd(ctx, c, th, sent.Turn, nil))(t)
	if status, _, _ := turnEnd(evs, sent.Turn); status != "done" {
		t.Errorf("the turn is %q", status)
	}
	took := time.Since(began)
	t.Logf("the turn was back and done after %s", took)
	if took > 15*time.Second {
		t.Errorf("it took %s", took)
	}
}

// The same on a Postgres database, whose tables it makes.
func TestDevPostgres(t *testing.T) {
	dsn := testkit.Database(t, "example")
	if !strings.HasPrefix(dsn, "postgres") {
		t.Skip("BOTCORE_TEST_DATABASE_URL is not set")
	}
	project := t.TempDir()
	d := startDev(t, project, "--no-tui", "--postgres", dsn)
	c := client.New(client.Config{URL: d.URL, Token: d.Token})
	if _, err := c.Create(t.Context(), client.NewThread{Scope: []string{"demo"}, Runtime: "echo"}); err != nil {
		t.Error(err)
	}
	if _, err := os.Stat(filepath.Join(project, ".botcore", "dev.db")); err == nil {
		t.Error("it made a SQLite file too")
	}
}
