//go:build unix

package killtest

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

var (
	buildOnce sync.Once
	buildDir  string
	buildErr  error
)

// server is where the module of the botcore binary is.
const server = "../../server"

// binaries builds the programs once per test run, and returns their directory.
func binaries(t *testing.T) string {
	t.Helper()
	if _, err := os.Stat(filepath.Join(server, "go.mod")); err != nil {
		t.Skipf("these tests need botcore's own module beside this one: %v", err)
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skipf("these tests build programs: %v", err)
	}
	buildOnce.Do(func() {
		if buildDir, buildErr = os.MkdirTemp("", "botcore-killtest-"); buildErr != nil {
			return
		}
		for _, b := range []struct{ name, dir, pkg string }{
			{"botcore", server, "./cmd/botcore"},
			{"runner", ".", "./cmd/runner"},
			{"fakeawman", ".", "./cmd/fakeawman"},
			{"fakeagent", ".", "./cmd/fakeagent"},
		} {
			cmd := exec.Command("go", "build", "-o", filepath.Join(buildDir, b.name), b.pkg)
			cmd.Dir = b.dir
			if out, err := cmd.CombinedOutput(); err != nil {
				buildErr = fmt.Errorf("building %s: %v\n%s", b.name, err, out)
				return
			}
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return buildDir
}

func TestMain(m *testing.M) {
	code := m.Run()
	if buildDir != "" {
		_ = os.RemoveAll(buildDir)
	}
	os.Exit(code)
}

// proc is a program that a test starts, kills and starts again. Its log goes on
// in the same file.
type proc struct {
	name string
	path string
	args []string
	env  []string
	log  string

	mu    sync.Mutex
	cmd   *exec.Cmd
	stdin io.Closer     // a helper ends when this closes
	ended chan struct{} // closed when the process is gone
}

// environ is the test's environment without what is meant for the test:
// botcore refuses a setting that it doesn't know.
func environ() []string {
	return slices.DeleteFunc(os.Environ(), func(v string) bool { return strings.HasPrefix(v, "BOTCORE_") })
}

func (p *proc) start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	f, err := os.OpenFile(p.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("%s: %w", p.name, err)
	}
	defer f.Close()
	cmd := exec.Command(p.path, p.args...)
	cmd.Env = append(environ(), p.env...)
	cmd.Stdout, cmd.Stderr = f, f
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("%s: %w", p.name, err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("%s: %w", p.name, err)
	}
	ended := make(chan struct{})
	p.cmd, p.stdin, p.ended = cmd, stdin, ended
	go func() {
		_ = cmd.Wait()
		close(ended)
	}()
	return nil
}

// kill ends the process the way a crash does, and returns when it is gone. It
// does nothing if the process has ended.
func (p *proc) kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil {
		_ = p.cmd.Process.Kill()
		<-p.ended
	}
}

// stop lets a helper end by itself, and kills it if it takes too long.
func (p *proc) stop() {
	p.mu.Lock()
	if p.cmd != nil {
		_ = p.stdin.Close()
		select {
		case <-p.ended:
		case <-time.After(15 * time.Second):
		}
	}
	p.mu.Unlock()
	p.kill()
}

// quit asks the runner to end by itself, which it does as after a SIGTERM. It
// doesn't wait for that, so the runner can be killed on its way.
func (p *proc) quit() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil {
		_ = p.stdin.Close()
	}
}

// signal sends the process a signal. SIGSTOP has it hang, until SIGCONT. A process that
// hangs can be killed.
func (p *proc) signal(sig os.Signal) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil {
		_ = p.cmd.Process.Signal(sig)
	}
}

func (p *proc) running() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil {
		return false
	}
	select {
	case <-p.ended:
		return false
	default:
		return true
	}
}

func (p *proc) logged() string {
	b, _ := os.ReadFile(p.log)
	return string(b)
}

func (p *proc) said(what string) bool { return strings.Contains(p.logged(), what) }
