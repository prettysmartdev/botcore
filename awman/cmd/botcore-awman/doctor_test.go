package main

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
	"github.com/prettysmartdev/botcore/awman/internal/runner"
	"github.com/prettysmartdev/botcore/awman/internal/single"
)

func TestDoctor(t *testing.T) {
	d := daemontest.Start(t)
	disk := func(size string) string { return "disk_path = \"" + d.Home() + "\"\ndisk_min_free = \"" + size + "\"" }
	for name, tc := range map[string]struct {
		file string
		env  func(string) string
		want []string // the lines, by how they begin
		fail string
	}{
		"all is well": {write(t, d.Socket(), disk("1KiB")), withToken, []string{
			"ok       config: ", "ok       token: BOTCORE_TOKEN is set", "ok       awman: awman 0.16", "ok       features: awman has what the runner needs, and runs 8 commands at once for 8 threads",
			"ok       runtimes: coder", "ok       disk: "}, ""},
		"no disk to watch": {write(t, d.Socket(), ""), withToken, []string{
			"ok       config: ", "ok ", "ok ", "ok ", "ok ", "ok       disk: not watched, since disk_path is not set"}, ""},
		"no space and no token": {write(t, d.Socket(), disk("1000TiB")), noToken, []string{
			"ok       config: ", "failed   token: BOTCORE_TOKEN is not set", "ok ", "ok ", "ok ", "failed   disk: too little space is free: "}, "2 of the checks failed"},
		"no awman": {write(t, filepath.Join(d.Home(), "none.sock"), ""), withToken, []string{
			"ok ", "ok ", "failed   awman: the awman daemon did not answer", "skipped  features: it needs awman", "skipped  runtimes: it needs awman", "ok "}, "1 of the checks failed"},
		"a bad config": {write(t, d.Socket(), "max_treads = 2\nfinish_timeout = \"x\""), withToken, []string{
			"failed   config: ", "ok ", "skipped  awman: it needs config", "skipped  features: it needs awman", "skipped  runtimes: it needs awman", "skipped  disk: it needs config"}, "1 of the checks failed"},
		"too many threads": {write(t, d.Socket(), "max_threads = 9"), withToken, []string{
			"ok ", "ok ", "ok ", "failed   features: max_threads is 9, and awman runs 8 commands at once", "ok ", "ok "}, "1 of the checks failed"},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			err := run(t.Context(), []string{"doctor", "-config", tc.file}, &out, io.Discard, tc.env)
			if tc.fail == "" && err != nil || tc.fail != "" && (err == nil || err.Error() != tc.fail) {
				t.Errorf("the error is %v, want %q", err, tc.fail)
			}
			lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
			if len(lines) != len(tc.want) {
				t.Fatalf("got %d lines, want %d:\n%s", len(lines), len(tc.want), &out)
			}
			for i, want := range tc.want {
				if !strings.HasPrefix(lines[i], want) {
					t.Errorf("line %d is %q, want it to begin with %q", i+1, lines[i], want)
				}
			}
		})
	}
}

// doctor is asked every few seconds while a runner works. It needs no lock and
// stops nothing.
func TestDoctorBesideARunner(t *testing.T) {
	d := daemontest.Start(t)
	release, err := single.Lock(d.Socket())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	started := make(chan struct{})
	d.Agent(func(ctx context.Context, _ *daemontest.Run) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	api := d.Client()
	s, err := api.CreateSession(t.Context(), "s", daemon.NewSession{Repo: "https://example.com/a/b", Branch: "b", Labels: map[string]string{runner.LabelThread: "thread-1"}})
	if err != nil {
		t.Fatal(err)
	}
	c, err := api.Submit(t.Context(), "c", daemon.NewCommand{Session: s.ID, Agent: "claude", Prompt: "work", Profile: "p"})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	if err := doctor(t.Context(), write(t, d.Socket(), ""), io.Discard, withToken); err != nil {
		t.Errorf("doctor says %v", err)
	}
	if got, err := api.Command(t.Context(), c.ID); err != nil || got.Status != daemon.Running {
		t.Errorf("the command is %+v, %v", got, err)
	}
}

// With too little space the runner starts, and waits. It connects to nobody.
func TestServeWaitsForSpace(t *testing.T) {
	d := daemontest.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	var errs bytes.Buffer
	err := serve(ctx, write(t, d.Socket(), "disk_path = \""+d.Home()+"\"\ndisk_min_free = \"1000TiB\""), &errs, withToken)
	if err != nil || !strings.Contains(errs.String(), "too little space is free, so the runner takes no threads") {
		t.Errorf("serve returned %v, and the log says\n%s", err, &errs)
	}
}
