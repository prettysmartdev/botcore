package daemon_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// EnvAwman names an awman program to test the client with. The test needs no
// Docker and no network: the repository that it asks for can't be reached.
const EnvAwman = "BOTCORE_TEST_AWMAN"

func TestRealDaemon(t *testing.T) {
	program := os.Getenv(EnvAwman)
	if program == "" {
		t.Skip(EnvAwman + " names no awman program")
	}
	home, err := os.MkdirTemp("", "aw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	const config = `{"daemon":{"features":{"worker":{"enabled":true,"push":{"enabled":true}}}}}`
	if err := os.WriteFile(filepath.Join(home, "config.json"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	start := func() *exec.Cmd {
		cmd := exec.Command(program, "daemon", "start")
		cmd.Dir = home
		cmd.Env = []string{"HOME=" + home, "AWMAN_HOME=" + home, "PATH=" + os.Getenv("PATH")}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	running := start()
	t.Cleanup(func() {
		_ = running.Process.Kill()
		_ = running.Wait()
	})
	t.Setenv("AWMAN_HOME", home)
	var c *daemon.Client
	up := func() {
		t.Helper()
		wait(t, "the daemon", func() bool {
			if c == nil {
				c, _ = daemon.Dial("")
			}
			if c == nil {
				return false
			}
			_, err := c.Status(t.Context())
			return err == nil
		})
	}
	up()
	defer c.Close()

	s, err := c.Status(t.Context())
	if err != nil || s.Version == "" || s.MaxJobs < 1 || len(s.Missing()) != 0 {
		t.Fatalf("got %+v, missing %v, %v", s, s.Missing(), err)
	}

	labels := map[string]string{"botcore/thread": "t=1"}
	n := daemon.NewSession{Repo: "https://127.0.0.1:1/app", Branch: "botcore/t", Base: "main", Push: true, Labels: labels}
	made, err := c.CreateSession(t.Context(), "k", n)
	if err != nil {
		t.Fatal(err)
	}
	var got daemon.Session
	wait(t, "the setup to fail", func() bool {
		if got, err = c.Session(t.Context(), made.ID); err != nil {
			t.Fatal(err)
		}
		return got.Setup == daemon.SetupFailed
	})
	if got.SetupError == "" || got.Labels["botcore/thread"] != "t=1" {
		t.Errorf("got %+v", got)
	}
	if list := ids(t, c, labels); !slices.Equal(list, []string{made.ID}) {
		t.Errorf("the list is %v", list)
	}
	if list, err := c.Unfinished(t.Context(), made.ID); err != nil || len(list) != 0 {
		t.Errorf("unfinished: %v, %v", list, err)
	}
	// awman refuses this before it reads what the prompt holds, so the options
	// are checked here and the prompt is not.
	_, err = c.Submit(t.Context(), "c", daemon.NewCommand{
		Session: made.ID, Agent: "claude", Model: "-m", Profile: "p", Resume: "r", Prompt: "--yolo", Labels: labels,
	})
	if daemon.Code(err) != "session_not_ready" {
		t.Errorf("a command: %v", err)
	}
	owned := daemon.Lease{Owner: "a", Epoch: 5, TTL: time.Minute}
	n.Lease = &owned
	mine, err := c.CreateSession(t.Context(), "leased", n)
	if err != nil || mine.LeaseState != daemon.LeaseHeld || mine.Epoch != owned.Epoch {
		t.Fatalf("a session with a lease: %+v, %v", mine, err)
	}
	n.Lease = nil
	leased := func(when string) {
		t.Helper()
		if _, err := c.Claim(t.Context(), mine.ID, owned); err != nil {
			t.Errorf("%s, renewing: %v", when, err)
		}
		for epoch, want := range map[uint64]string{daemon.NoLease: daemon.LeaseRequired, 4: daemon.LeaseLost, 6: daemon.LeaseLost} {
			_, err := c.Submit(t.Context(), "k", daemon.NewCommand{Session: mine.ID, Agent: "claude", Profile: "p", Prompt: "x", Epoch: epoch})
			if daemon.Code(err) != want {
				t.Errorf("%s, a command with the epoch %d: %v, want %s", when, epoch, err, want)
			}
			if err := c.CloseSession(t.Context(), mine.ID, epoch); daemon.Code(err) != want {
				t.Errorf("%s, closing with the epoch %d: %v, want %s", when, epoch, err, want)
			}
		}
	}
	wait(t, "the setup of the leased one to fail", func() bool {
		got, err := c.Session(t.Context(), mine.ID)
		return err == nil && got.Setup == daemon.SetupFailed
	})
	leased("with a lease")
	other := daemon.Lease{Owner: "b", Epoch: 6, TTL: time.Minute}
	if _, err := c.Claim(t.Context(), mine.ID, other); err != nil {
		t.Errorf("taking over: %v", err)
	}
	if _, err := c.Claim(t.Context(), mine.ID, owned); daemon.Code(err) != daemon.LeaseLost {
		t.Errorf("renewing what is lost: %v", err)
	}
	if err := c.Release(t.Context(), mine.ID, 6); err != nil {
		t.Errorf("releasing: %v", err)
	}
	if err := c.Release(t.Context(), mine.ID, 6); err != nil {
		t.Errorf("releasing again: %v", err)
	}
	if _, err := c.Claim(t.Context(), mine.ID, other); daemon.Code(err) != daemon.LeaseLost {
		t.Errorf("renewing what was released: %v", err)
	}
	owned.Epoch = 7
	if _, err := c.Claim(t.Context(), mine.ID, owned); err != nil {
		t.Errorf("a higher epoch after a release: %v", err)
	}
	if err := c.Cancel(t.Context(), "cmd_00000000000000000000000000000000"); !daemon.NotFound(err) {
		t.Errorf("cancel: %v", err)
	}
	if _, err := events(t.Context(), c, "cmd_00000000000000000000000000000000", ""); !daemon.NotFound(err) {
		t.Errorf("events: %v", err)
	}

	// A key still works after the daemon was killed.
	_ = running.Process.Kill()
	_ = running.Wait()
	if _, err := c.Status(t.Context()); err == nil {
		t.Error("a dead daemon answered")
	}
	time.Sleep(100 * time.Millisecond)
	running = start()
	up()
	if again, err := c.CreateSession(t.Context(), "k", n); err != nil || again.ID != made.ID {
		t.Errorf("the key again: %+v, %v", again, err)
	}
	// awman closes a session whose clone is not there when it starts, and its
	// lease goes with it. Closing it once more is no error.
	if got, err := c.Session(t.Context(), mine.ID); err != nil || !got.Closing || got.Epoch != 7 || got.LeaseState != daemon.LeaseFreed {
		t.Errorf("the leased session after the restart: %+v, %v", got, err)
	}
	if _, err := c.Claim(t.Context(), mine.ID, owned); err == nil {
		t.Error("a closed session gave a lease")
	}
	if err := c.CloseSession(t.Context(), mine.ID, 7); err != nil {
		t.Errorf("closing what awman had closed: %v", err)
	}
	n.Branch = "botcore/u"
	if _, err := c.CreateSession(t.Context(), "k", n); daemon.Code(err) != "idempotency_conflict" {
		t.Errorf("the key for something else: %v", err)
	}
	for _, id := range []string{made.ID, "ses_00000000000000000000000000000000"} {
		if err := c.CloseSession(t.Context(), id, daemon.NoLease); err != nil {
			t.Errorf("closing: %v", err)
		}
	}
	if list := ids(t, c, labels); len(list) != 0 {
		t.Errorf("after the close: %v", list)
	}
}
