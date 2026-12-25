package example_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/testkit"
)

// devBotcore is a "botcore dev" of a project.
type devBotcore struct {
	URL, Token string
	cmd        *exec.Cmd
	log        string
}

func startDev(t *testing.T, project string, args ...string) *devBotcore {
	t.Helper()
	botcore, _ := binaries(t)
	d := &devBotcore{log: filepath.Join(t.TempDir(), "dev.log")}
	log := must(os.Create(d.log))(t)
	defer log.Close()
	d.cmd = exec.Command(botcore, append([]string{"dev"}, args...)...)
	d.cmd.Dir, d.cmd.Stderr = project, log
	// The default is that of "botcore serve", and the tests that kill something would
	// wait for it.
	d.cmd.Env = append(os.Environ(), "BOTCORE_LEASE_TTL=4s")
	out := must(d.cmd.StdoutPipe())(t)
	if err := d.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = d.cmd.Process.Kill()
		_ = d.cmd.Wait()
		if t.Failed() {
			t.Logf("botcore dev:\n%s", d.said(t))
		}
	})
	lines := bufio.NewScanner(out)
	for lines.Scan() {
		if v, ok := strings.CutPrefix(strings.TrimSpace(lines.Text()), "BOTCORE_URL="); ok {
			d.URL = v
		}
		if v, ok := strings.CutPrefix(strings.TrimSpace(lines.Text()), "BOTCORE_TOKEN="); ok {
			d.Token = v
			return d
		}
	}
	t.Fatalf("botcore dev has ended:\n%s", d.said(t))
	return nil
}

func (d *devBotcore) said(t *testing.T) string { return string(must(os.ReadFile(d.log))(t)) }

// The files that "botcore init" writes compile, and work with a "botcore dev" in the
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
	if out, err := command(botcore, "init", "--lang", "go").CombinedOutput(); err != nil {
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
	// The client comes first. The log says what is missing.
	asked := command(starter, "client", "good morning")
	var reply bytes.Buffer
	asked.Stdout, asked.Stderr = &reply, &reply
	if err := asked.Start(); err != nil {
		t.Fatal(err)
	}
	for began := time.Now(); !strings.Contains(d.said(t), "no runner that is connected here serves its runtime  runtime=echo"); time.Sleep(50 * time.Millisecond) {
		if time.Since(began) > 20*time.Second {
			t.Fatal("nothing says that there is no runner")
		}
	}
	runner := command(starter, "runner")
	if err := runner.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- asked.Wait() }()
	select {
	case err := <-ended:
		if err != nil || reply.String() != "You said: good morning \n{\"status\":\"done\"}\n" {
			t.Errorf("the client says %q, %v", reply.String(), err)
		}
	case <-time.After(30 * time.Second):
		_ = asked.Process.Kill()
		t.Error("the client got no reply")
	}

	// The usual day: the runner is killed in the middle of a reply and started again.
	long := strings.TrimSpace(strings.Repeat("word ", 60)) // three seconds
	asked = command(starter, "client", long)
	reply.Reset()
	asked.Stdout, asked.Stderr = &reply, &reply
	if err := asked.Start(); err != nil {
		t.Fatal(err)
	}
	starts := func() int { return strings.Count(d.said(t), "turn started") }
	until := func(n int) time.Duration {
		t.Helper()
		began := time.Now()
		for ; starts() < n; time.Sleep(20 * time.Millisecond) {
			if time.Since(began) > 30*time.Second {
				t.Fatalf("%d turns have started; want %d", starts(), n)
			}
		}
		return time.Since(began)
	}
	until(2)
	if err := runner.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = runner.Wait()
	runner = command(starter, "runner")
	if err := runner.Start(); err != nil {
		t.Fatal(err)
	}
	took := until(3)
	t.Logf("the new runner had the turn after %s", took)
	if took > 15*time.Second {
		t.Errorf("the new runner waited %s for the turn", took)
	}
	if err := asked.Wait(); err != nil || !strings.HasSuffix(reply.String(), "You said: "+long+" \n{\"status\":\"done\"}\n") {
		t.Errorf("after the restart, the client says %q, %v", reply.String(), err)
	}

	// It stops when it is asked to, also in the middle of a reply, and the next runner
	// goes on with that.
	long = strings.TrimSpace(strings.Repeat("word ", 300)) // fifteen seconds
	asked = command(starter, "client", long)
	asked.Stdout, asked.Stderr = nil, nil
	if err := asked.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = asked.Process.Kill(); _ = asked.Wait() }()
	until(4)
	asking := time.Now()
	if err := runner.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := runner.Wait(); err != nil {
		t.Errorf("the runner stops with %v", err)
	}
	if took := time.Since(asking); took > 10*time.Second {
		t.Errorf("the runner took %s to stop", took)
	}
	runner = command(starter, "runner")
	if err := runner.Start(); err != nil {
		t.Fatal(err)
	}
	t.Logf("after a clean stop, the next runner had the turn after %s", until(5))
	if err := runner.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := runner.Wait(); err != nil {
		t.Errorf("the second runner stops with %v", err)
	}
	for _, want := range []string{"turn started   echo  thread ", "turn done      echo  thread "} {
		if !strings.Contains(d.said(t), want) {
			t.Errorf("the log has no %q", want)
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
	if err := d.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = d.cmd.Wait()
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
