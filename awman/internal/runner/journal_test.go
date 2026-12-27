package runner

import (
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// journaled is a runtime with a journal.
func journaled(c *config.Runtime) {
	c.Manifest = "journaled"
	c.Agent, c.Journal, c.OnInterrupt, c.Snapshot = config.JournalAgent, true, "", config.SnapshotCall
}

func TestOnlyAJournalReplays(t *testing.T) {
	for journal, want := range map[bool]runtime.Capabilities{false: {}, true: {Replay: true}} {
		if got := New(config.Runtime{Journal: journal}, nil, Options{}).Capabilities(); got != want {
			t.Errorf("with journal = %v the capabilities are %+v, want %+v", journal, got, want)
		}
	}
}

func TestWhatAJournalNeeds(t *testing.T) {
	all := daemon.Status{Secrets: true, Snapshots: true, HostAddress: "127.0.0.1"}
	for name, tc := range map[string]struct {
		change func(*daemon.Status)
		want   string // empty if it fits
	}{
		"all":                            {func(*daemon.Status) {}, ""},
		"IPv6":                           {func(s *daemon.Status) { s.HostAddress = "fd00::1" }, ""},
		"no secrets":                     {func(s *daemon.Status) { s.Secrets = false }, "(command_secrets)"},
		"no snapshots":                   {func(s *daemon.Status) { s.Snapshots = false }, "(workspace_snapshots)"},
		"no address":                     {func(s *daemon.Status) { s.HostAddress = "" }, "(host_access)"},
		"nothing":                        {func(s *daemon.Status) { *s = daemon.Status{} }, "(command_secrets, workspace_snapshots, host_access)"},
		"every address":                  {func(s *daemon.Status) { s.HostAddress = "0.0.0.0" }, "not the address of one interface"},
		"every IPv6 address":             {func(s *daemon.Status) { s.HostAddress = "::" }, "not the address of one interface"},
		"every IPv6 address with a zone": {func(s *daemon.Status) { s.HostAddress = "::%lo" }, "not the address of one interface"},
		"every address, mapped":          {func(s *daemon.Status) { s.HostAddress = "::ffff:0.0.0.0" }, "not the address of one interface"},
		"a name":                         {func(s *daemon.Status) { s.HostAddress = "localhost" }, "not the address of one interface"},
		"an address and port":            {func(s *daemon.Status) { s.HostAddress = "127.0.0.1:1" }, "not the address of one interface"},
	} {
		t.Run(name, func(t *testing.T) {
			st := all
			tc.change(&st)
			err := New(config.Runtime{Name: "coder", Journal: true}, nil, Options{Journal: &host{}}).Fits(st)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
			if err := New(config.Runtime{}, nil, Options{}).Fits(st); err != nil {
				t.Errorf("without a journal: %v", err)
			}
		})
	}
}

// Without a journal to serve, a turn that runs again would repeat all that its
// agent did. So the runtime is refused.
func TestJournalNeedsAHost(t *testing.T) {
	err := New(config.Runtime{Name: "coder", Journal: true}, nil, Options{}).Fits(daemon.Status{Secrets: true, Snapshots: true, HostAddress: "127.0.0.1"})
	if err == nil || !strings.Contains(err.Error(), "without a journal to serve") {
		t.Errorf("got %v", err)
	}
}

// awman can be another one than at the runner's start. A thread is refused
// before anything is cloned, and so is a turn of a thread that is open.
func TestThreadIsRefusedWithoutWhatAJournalNeeds(t *testing.T) {
	f := start(t, setup{cfg: journaled, api: func(f *fixture, _ *process) { f.d.SecretsOff(true) }})
	f.fails("one", "lacks what that needs (command_secrets)")
	f.wantSessions(0)
	f.d.SecretsOff(false)
	f.must("two")
	f.d.HostAddress("")
	f.fails("three", "lacks what that needs (host_access)")
	f.wantStarts("one", 0)
	f.wantStarts("three", 0)
	f.d.HostAddress("127.0.0.2")
	f.must("four")
}
