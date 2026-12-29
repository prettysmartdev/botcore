package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
)

func withToken(name string) string {
	if name == "BOTCORE_TOKEN" {
		return "token"
	}
	return ""
}

func noToken(string) string { return "" }

// write makes a configuration file. Nothing listens at its botcore, because no
// test here may get that far.
func write(t *testing.T, socket, more string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "botcore-awman.toml")
	text := "botcore = \"http://127.0.0.1:1\"\nawman_socket = \"" + socket + "\"\n" + more +
		"\n[[runtime]]\nname = \"coder\"\nagent = \"claude\"\n"
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestCommands(t *testing.T) {
	for name, tc := range map[string]struct {
		args            []string
		out, errs, fail string
	}{
		"nothing":          {errs: "Usage:", fail: "no command given"},
		"unknown":          {args: []string{"walk"}, fail: `unknown command "walk"`},
		"version":          {args: []string{"version"}, out: version + "\n"},
		"help":             {args: []string{"help"}, out: "Usage:"},
		"-h":               {args: []string{"-h"}, out: "Usage:"},
		"--help":           {args: []string{"--help"}, out: "Usage:"},
		"run with more":    {args: []string{"run", "now"}, fail: `got "now"`},
		"run, bad flag":    {args: []string{"run", "-fast"}, errs: "-config", fail: "not defined: -fast"},
		"doctor with more": {args: []string{"doctor", "now"}, fail: `doctor takes no arguments, and got "now"`},
		"run, no config":   {args: []string{"run", "-config", "/nowhere/x.toml"}, fail: "/nowhere/x.toml"},
	} {
		t.Run(name, func(t *testing.T) {
			var out, errs bytes.Buffer
			err := run(t.Context(), tc.args, &out, &errs, withToken)
			if tc.fail == "" && err != nil || tc.fail != "" && (err == nil || !strings.Contains(err.Error(), tc.fail)) {
				t.Errorf("the error is %v, want %q", err, tc.fail)
			}
			if !strings.Contains(out.String(), tc.out) || tc.out == "" && out.Len() > 0 {
				t.Errorf("the output is %q, want %q", out.String(), tc.out)
			}
			if !strings.Contains(errs.String(), tc.errs) || tc.errs == "" && errs.Len() > 0 {
				t.Errorf("the error output is %q, want %q", errs.String(), tc.errs)
			}
		})
	}
}

// An image that has an awman beside the runner says which.
func TestVersionOfAnImage(t *testing.T) {
	awmanVersion = "v0.15.3"
	defer func() { awmanVersion = "" }()
	var out bytes.Buffer
	if err := run(t.Context(), []string{"version"}, &out, io.Discard, noToken); err != nil || out.String() != version+"\nawman v0.15.3\n" {
		t.Errorf("got %q, %v", out.String(), err)
	}
}

func TestServeRefuses(t *testing.T) {
	d := daemontest.Start(t)
	old := oldDaemon(t)
	for name, tc := range map[string]struct {
		file string
		env  func(string) string
		want string
	}{
		"no token":         {write(t, d.Socket(), ""), noToken, "BOTCORE_TOKEN is not set"},
		"a bad config":     {write(t, d.Socket(), "max_treads = 2"), withToken, `unknown setting "max_treads"`},
		"no daemon":        {write(t, filepath.Join(d.Home(), "none.sock"), ""), withToken, "the awman daemon did not answer"},
		"an old daemon":    {write(t, old, ""), withToken, "awman 0.9.0 lacks what the runner needs (idempotency,"},
		"no disk":          {write(t, d.Socket(), "disk_path = \"/nowhere/at/all\"\ndisk_min_free = \"1KiB\""), withToken, "asking how much space is free at /nowhere/at/all"},
		"too many threads": {write(t, d.Socket(), "max_threads = 9"), withToken, "max_threads is 9, and awman runs 8 commands at once"},
	} {
		t.Run(name, func(t *testing.T) {
			err := serve(t.Context(), tc.file, io.Discard, tc.env)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("serve returned %v, want %q", err, tc.want)
			}
		})
	}
	if len(d.Sessions()) > 0 || len(d.Commands()) > 0 {
		t.Error("something was started")
	}
}

// With max_threads left out, the file's default has to fit too.
func TestServeChecksTheDefault(t *testing.T) {
	d := daemontest.Start(t)
	d.MaxJobs(2)
	err := serve(t.Context(), write(t, d.Socket(), ""), io.Discard, withToken)
	if err == nil || !strings.Contains(err.Error(), "max_threads is 8, and awman runs 2") {
		t.Errorf("serve returned %v", err)
	}
}

func TestServeStopsWithItsContext(t *testing.T) {
	d := daemontest.Start(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := serve(ctx, write(t, d.Socket(), ""), io.Discard, withToken); err == nil {
		t.Error("serve reports no error although it never got to work")
	}
}

// oldDaemon is an awman that knows only labels, and returns its socket.
func oldDaemon(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "aw") // t.TempDir can be too long for a socket
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "api.sock")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	s := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"version":"0.9.0","capabilities":["labels"],"max_concurrent_jobs":100}`)
	})}
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() { _ = s.Close() })
	return socket
}

// A journal needs more of awman, and the runner says what is missing before it
// does anything.
func TestServeRefusesAJournal(t *testing.T) {
	d := daemontest.Start(t)
	d.SecretsOff(true)
	d.HostAddress("")
	journal := "\n[[runtime]]\nname = \"replays\"\nagent = \"aw\"\nmanifest = \"m\"\njournal = true\n"
	refused := func(want string) {
		t.Helper()
		err := serve(t.Context(), write(t, d.Socket(), journal), io.Discard, withToken)
		if err == nil || !strings.Contains(err.Error(), `the runtime "replays" has journal = true`) || !strings.Contains(err.Error(), want) {
			t.Errorf("serve returned %v, want %q", err, want)
		}
	}
	refused("(command_secrets, host_access)")
	d.SecretsOff(false)
	d.HostAddress("127.0.0.1")

	// The port is in aw's manifest, so no other one will do.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	journal = fmt.Sprintf("journal_port = %d\n", l.Addr().(*net.TCPAddr).Port) + journal
	err = serve(t.Context(), write(t, d.Socket(), journal), io.Discard, withToken)
	if err == nil || !strings.Contains(err.Error(), "the journal can't listen on "+l.Addr().String()) {
		t.Errorf("serve returned %v with the journal's port taken", err)
	}
}

func TestFits(t *testing.T) {
	without := daemon.Needed[1:]
	for name, tc := range map[string]struct {
		threads int
		status  daemon.Status
		want    string // empty if it fits
	}{
		"just":                {8, daemon.Status{Capabilities: daemon.Needed, MaxJobs: 8}, ""},
		"too many threads":    {9, daemon.Status{Capabilities: daemon.Needed, MaxJobs: 8}, "max_threads is 9"},
		"no limit known":      {9, daemon.Status{Capabilities: daemon.Needed}, ""},
		"one capability less": {1, daemon.Status{Version: "0.14", Capabilities: without, MaxJobs: 8}, "awman 0.14 lacks what the runner needs (" + daemon.Needed[0] + ")"},
		"no capability":       {1, daemon.Status{MaxJobs: 8}, strings.Join(daemon.Needed, ", ")},
	} {
		t.Run(name, func(t *testing.T) {
			err := fits(&config.Config{MaxThreads: tc.threads}, tc.status)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
		})
	}
}
