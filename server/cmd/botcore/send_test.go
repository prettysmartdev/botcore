package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/cli"
)

// The program finds its own botcore dev, and the errors of the client get their exit
// codes.
func TestDevSend(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dev")
	p, _ := dev(t, dir)
	send := func(args ...string) (int, string) {
		t.Helper()
		s := start(t, nil, func(e *cli.Env) { e.Send = sendTo }, append([]string{"dev", "send", "--dir", dir}, args...)...)
		return s.wait(t), s.log.String()
	}
	if exit, log := send("hello"); exit != 1 || !strings.Contains(log, "no runner is connected") || !strings.Contains(log, "Fix: start a runner") {
		t.Errorf("without a runner: exit %d, %s", exit, log)
	}
	if exit, log := send("hello", "--thread", "th_none"); exit != 1 || !strings.Contains(log, "there is no thread th_none") {
		t.Errorf("an unknown thread: exit %d, %s", exit, log)
	}
	p.end(t)
	if exit, log := send("hello"); exit != 1 || !strings.Contains(log, `Fix: start "botcore dev"`) {
		t.Errorf("after its end: exit %d, %s", exit, log)
	}
}

// The command to go on with a thread can be copied as botcore was called.
func TestCalled(t *testing.T) {
	for as, want := range map[string]string{"botcore": "botcore", "bin/botcore": "bin/botcore", "./botcore": "./botcore",
		"/usr/local/bin/botcore": "botcore", "my dir/botcore": "botcore"} {
		if got := called(as); got != want {
			t.Errorf("called(%q) is %q, want %q", as, got, want)
		}
	}
}
