//go:build unix

package testkit

import (
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

// Program is a Go program to build: the package Pkg of the module in Dir.
type Program struct{ Out, Dir, Pkg string }

// Build builds programs, with the modules of this repository as they are here.
func Build(programs ...Program) error {
	for _, p := range programs {
		cmd := exec.Command("go", "build", "-o", p.Out, p.Pkg)
		cmd.Dir = p.Dir
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("building %s: %w\n%s", p.Pkg, err, out)
		}
	}
	return nil
}

// Migrate has a botcore bring its database up to date. env is its whole
// environment.
func Migrate(t testing.TB, botcore string, env []string) {
	t.Helper()
	cmd := exec.Command(botcore, "migrate")
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("migrate: %v\n%s", err, out)
	}
}

// Serving is in the log of a botcore that listens.
const Serving = "botcore is serving"

// Botcore is a botcore process that a test can stop, and start again at the same
// address.
type Botcore struct {
	t    testing.TB
	addr *Addr
	cmd  func(listen string) *exec.Cmd
	log  string

	mu  sync.Mutex
	run *Process
}

// Serve starts a botcore and waits until it serves. cmd makes the command that has
// it listen at an address. If that names a database and no installation key, Serve gives
// it the Key of the database. It returns an error if botcore doesn't get the address.
func Serve(t testing.TB, addr *Addr, log string, cmd func(listen string) *exec.Cmd) (*Botcore, error) {
	b := &Botcore{t: t, addr: addr, cmd: cmd, log: log}
	t.Cleanup(func() {
		if p := b.Process(); p != nil {
			p.Kill()
		}
	})
	return b, b.try()
}

func (b *Botcore) try() error {
	cmd := b.cmd(b.addr.String())
	if err := withKey(cmd); err != nil {
		return err
	}
	p, err := Start(cmd, b.log)
	if err != nil {
		return err
	}
	b.mu.Lock()
	b.run = p
	b.mu.Unlock()
	return b.addr.Await(p, Serving)
}

// URL is where botcore is, also while it is down.
func (b *Botcore) URL() string { return b.addr.URL() }

// Process is the process that was started last.
func (b *Botcore) Process() *Process {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.run
}

// Start starts a botcore again that was killed or stopped, and waits until it
// serves. Where Reserve can't keep the address, somebody else can have it for a
// moment.
func (b *Botcore) Start() {
	b.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		err := b.try()
		if err == nil {
			return
		}
		if !strings.Contains(err.Error(), inUse) || time.Now().After(deadline) {
			b.t.Fatal(err)
		}
	}
}

// Crash kills botcore.
func (b *Botcore) Crash() { b.Process().Kill() }

// Stop tells botcore to stop, as a deploy does. The test fails if it doesn't, or
// ends with an error.
func (b *Botcore) Stop() {
	b.t.Helper()
	p := b.Process()
	if !p.Terminate() {
		b.t.Error("botcore goes on after SIGTERM")
		p.Kill()
	} else if code := p.Code(); code != 0 {
		b.t.Errorf("botcore ended with code %d after SIGTERM", code)
	}
}
