//go:build unix

package main

import (
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
)

// heard is the log of a process.
type heard struct {
	mu   sync.Mutex
	text strings.Builder
}

func (h *heard) Write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.text.Write(p)
}

func (h *heard) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.text.String()
}

func (h *heard) wait(t *testing.T, text string) {
	t.Helper()
	await.Until(t, "the log to say "+text, func() bool { return strings.Contains(h.String(), text) })
}

func binaryServing(t *testing.T, env ...string) (*exec.Cmd, *heard) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "serve", "--listen", "127.0.0.1:0")
	cmd.Env = append(append(os.Environ(), "BOTCORE_TEST_AS_BINARY=1", "BOTCORE_INSTALLATION_KEY="+dbtest.Key.Reveal()), env...)
	log := &heard{}
	cmd.Stdout, cmd.Stderr = io.Discard, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the log:\n%s", log)
		}
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return cmd, log
}

// A second signal neither shortens the drain nor kills the process in its stop.
func TestSignalTwice(t *testing.T) {
	db := "BOTCORE_DATABASE_URL=sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
	migrate := exec.Command(os.Args[0], "migrate")
	migrate.Env = append(os.Environ(), "BOTCORE_TEST_AS_BINARY=1", db)
	if out, err := migrate.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	cmd, log := binaryServing(t, db, "BOTCORE_DRAIN_DELAY=1s")
	log.wait(t, "botcore is serving")
	began := time.Now()
	for range 3 {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		log.wait(t, "botcore is about to stop")
	}
	if err := cmd.Wait(); err != nil {
		t.Errorf("it ended with %v\n%s", err, log)
	}
	if took := time.Since(began); took < time.Second || !strings.Contains(log.String(), "botcore has stopped") {
		t.Errorf("it ended after %v:\n%s", took, log)
	}
}

// While botcore waits for the database at its start, a signal ends it at once, as a stop
// that was asked for.
func TestSignalInTheStart(t *testing.T) {
	hangs, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer hangs.Close()
	called := make(chan net.Conn, 10)
	go func() {
		for {
			c, err := hangs.Accept()
			if err != nil {
				return
			}
			called <- c
		}
	}()
	cmd, log := binaryServing(t, "BOTCORE_DATABASE_URL=postgres://botcore@"+hangs.Addr().String()+"/botcore?sslmode=disable")
	defer await.Get(t, "a call to the database", called).Close()
	began := time.Now()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Errorf("it ended with %v", err)
	}
	if took := time.Since(began); took > 5*time.Second || !strings.Contains(log.String(), "before it served") {
		t.Errorf("it ended after %v:\n%s", took, log)
	}
}
