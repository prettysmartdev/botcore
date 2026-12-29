package config

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const whole = `
botcore = "https://botcore.internal"
max_threads = 4
awman_socket = "/run/awman.sock"

[[runtime]]
name = "coder"
agent = "claude"

[[runtime]]
name = "reviewer"
agent = "claude"
model = "claude-sonnet-5-6"
on_interrupt = "stop"
repos = ["https://github.com/acme/*"]
`

func TestParse(t *testing.T) {
	c, err := Parse(whole)
	if err != nil {
		t.Fatal(err)
	}
	if c.Botcore != "https://botcore.internal" || c.MaxThreads != 4 || c.Socket != "/run/awman.sock" || len(c.Runtimes) != 2 {
		t.Fatalf("got %+v", c)
	}
	// on_interrupt left out is stop, and never anything that runs a turn again.
	if got := c.Runtimes[0].OnInterrupt; got != Stop {
		t.Errorf("on_interrupt left out is %q, want %q", got, Stop)
	}
	if got := c.Runtimes[0].Snapshot; got != SnapshotTurn {
		t.Errorf("snapshot left out is %q, want %q", got, SnapshotTurn)
	}
	if r := c.Runtimes[1]; r.Model != "claude-sonnet-5-6" || r.OnInterrupt != Stop || len(r.Repos) != 1 {
		t.Errorf("got %+v", r)
	}
}

func TestDefaults(t *testing.T) {
	c, err := Parse("botcore = \"http://localhost:8080\"\n[[runtime]]\nname = \"a\"\nagent = \"claude\"\n")
	if err != nil {
		t.Fatal(err)
	}
	if c.JournalPort != DefaultJournalPort {
		t.Errorf("journal_port is %d, want %d", c.JournalPort, DefaultJournalPort)
	}
	if c.MaxThreads != DefaultMaxThreads {
		t.Errorf("max_threads is %d, want %d", c.MaxThreads, DefaultMaxThreads)
	}
	// No limit and no check unless the file asks for it.
	if c.FinishTimeout != 0 || c.DiskPath != "" || c.DiskMinFree != 0 || c.Runtimes[0].TurnTimeout != 0 {
		t.Errorf("got %+v", c)
	}
}

func TestLimits(t *testing.T) {
	c, err := Parse(`
botcore = "http://b"
finish_timeout = "10m"
disk_path = "/var/lib/awman-space"
disk_min_free = "5GiB"

[[runtime]]
name = "limited"
agent = "claude"
turn_timeout = "1h30m"

[[runtime]]
name = "free"
agent = "claude"
turn_timeout = "0s"
`)
	if err != nil {
		t.Fatal(err)
	}
	if c.FinishTimeout != 10*time.Minute || c.DiskPath != "/var/lib/awman-space" || c.DiskMinFree != 5<<30 {
		t.Errorf("got %+v", c)
	}
	if a, b := c.Runtimes[0].TurnTimeout, c.Runtimes[1].TurnTimeout; a != 90*time.Minute || b != 0 {
		t.Errorf("the limits are %v and %v", a, b)
	}
}

func TestSize(t *testing.T) {
	for text, want := range map[string]uint64{
		"1KiB": 1 << 10, "500MiB": 500 << 20, "5GiB": 5 << 30, "2TiB": 2 << 40,
		"1Ki": 1 << 10, "500Mi": 500 << 20, "5Gi": 5 << 30, "2Ti": 2 << 40, "5 GiB": 5 << 30,
	} {
		if got, err := size(text); err != nil || got != want {
			t.Errorf("%q is %d, %v, want %d", text, got, err, want)
		}
	}
	for _, text := range []string{"", "5", "5GB", "5G", "5gib", "-5GiB", "0.5GiB", "1e3GiB", "GiB", "0GiB", "5GiB more", "99999999999999999999GiB", "9999999999TiB"} {
		if got, err := size(text); err == nil {
			t.Errorf("%q was read as %d", text, got)
		}
	}
}

func TestJournal(t *testing.T) {
	c, err := Parse(`
botcore = "http://b"
journal_port = 7100

[[runtime]]
name = "coder"
agent = "aw"
manifest = "botcore-1_y"
journal = true

[runtime.effects]
bash = "once"
"mcp/list" = "pure"
write_file = "idempotent"

[[runtime]]
name = "older"
agent = "aw"
manifest = "botcore-1_y"
journal = true
snapshot = "turn"
allow_older_files = true

[[runtime]]
name = "call"
agent = "aw"
manifest = "botcore-1_y"
journal = true
snapshot = "call"

[[runtime]]
name = "plain"
agent = "aw"
snapshot = "turn"
`)
	if err != nil {
		t.Fatal(err)
	}
	if c.JournalPort != 7100 {
		t.Errorf("the port is %d", c.JournalPort)
	}
	for i, want := range []string{SnapshotCall, SnapshotTurn, SnapshotCall, SnapshotTurn} {
		if got := c.Runtimes[i].Snapshot; got != want {
			t.Errorf("the snapshots of %s are %q, want %q", c.Runtimes[i].Name, got, want)
		}
	}
	// A journal has nothing to do with on_interrupt.
	for i, want := range []string{"", "", "", Stop} {
		if got := c.Runtimes[i].OnInterrupt; got != want {
			t.Errorf("on_interrupt of %s is %q, want %q", c.Runtimes[i].Name, got, want)
		}
	}
	if got := c.Runtimes[0].Manifest; got != "botcore-1_y" {
		t.Errorf("the manifest is %q", got)
	}
	if got := c.Runtimes[0].Effects; !maps.Equal(got, map[string]string{"bash": Once, "mcp/list": Pure, "write_file": Idempotent}) {
		t.Errorf("the effects are %v", got)
	}
}

func TestProblems(t *testing.T) {
	const head = "botcore = \"http://b\"\n"
	entry := func(more string) string { return head + "[[runtime]]\nname = \"a\"\nagent = \"claude\"\n" + more }
	aw := func(more string) string {
		return head + "[[runtime]]\nname = \"a\"\nagent = \"aw\"\nmanifest = \"m\"\njournal = true\n" + more
	}
	journalOf := func(manifest string) string {
		return head + "[[runtime]]\nname = \"a\"\nagent = \"aw\"\njournal = true\nmanifest = \"" + manifest + "\"\n"
	}
	for name, tc := range map[string]struct{ text, want string }{
		"no botcore":         {"[[runtime]]\nname = \"a\"\nagent = \"x\"\n", `"botcore" is missing`},
		"no runtime":         {head, "no [[runtime]] entry"},
		"no name":            {head + "[[runtime]]\nagent = \"x\"\n", `"name" is missing`},
		"no agent":           {head + "[[runtime]]\nname = \"a\"\n", `"agent" is missing`},
		"same name":          {entry("[[runtime]]\nname = \"a\"\nagent = \"x\"\n"), "another runtime"},
		"negative threads":   {"max_threads = -1\n" + entry(""), "must be 1 or more"},
		"typo at the top":    {"max_thread = 3\n" + entry(""), `unknown setting "max_thread"`},
		"typo in an entry":   {entry("on_interupt = \"stop\"\n"), `unknown setting "runtime.on_interupt"`},
		"continue":           {entry("on_interrupt = \"continue\"\n"), "not built yet"},
		"rerun":              {entry("on_interrupt = \"rerun\"\n"), "not built yet"},
		"snapshot call":      {entry("snapshot = \"call\"\n"), "needs the journal"},
		"snapshot unknown":   {entry("snapshot = \"often\"\n"), `not one of "turn" and "call"`},
		"other interrupt":    {entry("on_interrupt = \"retry\"\n"), "not one of"},
		"journal of claude":  {entry("journal = true\n"), `journal = true works only with agent = "aw", and not with "claude"`},
		"journal and turn":   {aw("snapshot = \"turn\"\n"), "set allow_older_files = true"},
		"journal and stop":   {aw("on_interrupt = \"stop\"\n"), `"on_interrupt" has no meaning with journal = true`},
		"journal and rerun":  {aw("on_interrupt = \"rerun\"\n"), `"on_interrupt" has no meaning with journal = true`},
		"journal and typo":   {aw("on_interrupt = \"retry\"\n"), "not one of"},
		"port 0":             {"journal_port = 0\n" + entry(""), `"journal_port" is 0`},
		"port too high":      {"journal_port = 65536\n" + entry(""), `"journal_port" is 65536`},
		"unknown effect":     {aw("effects = { bash = \"twice\" }\n"), `the effect of the tool "bash" in "effects" is "twice"`},
		"unnamed tool":       {aw("effects = { \"\" = \"once\" }\n"), "a tool without a name"},
		"no manifest":        {head + "[[runtime]]\nname = \"a\"\nagent = \"aw\"\njournal = true\n", `"manifest" is missing`},
		"manifest path":      {journalOf("../aw.toml"), `"manifest" is "../aw.toml", and must be a plain name`},
		"manifest file":      {journalOf("botcore.toml"), `"manifest" is "botcore.toml", and must be the name without ".toml"`},
		"manifest dots":      {journalOf(".."), "must be a plain name"},
		"manifest dash":      {journalOf("-m"), "must be a plain name"},
		"manifest backslash": {journalOf(`a\\b`), "must be a plain name"},
		"manifest line":      {journalOf(`a\n`), "must be a plain name"},
		"manifest capital":   {journalOf("Runner"), "must be a plain name"},
		"manifest dot":       {journalOf("runner.v1"), "must be a plain name"},
		"manifest space":     {journalOf("a b"), "must be a plain name"},
		"manifest alone":     {entry("manifest = \"m\"\n"), `"manifest" has a meaning only with journal = true`},
		"effects alone":      {entry("effects = { bash = \"pure\" }\n"), `"effects" has a meaning only with journal = true`},
		"older files alone":  {entry("allow_older_files = true\n"), `"allow_older_files" has a meaning only with journal = true`},
		"bad pattern":        {entry("repos = [\"https://[\"]\n"), "can't be read"},
		"empty pattern":      {entry("repos = [\"\"]\n"), "can't be read"},
		"agent option":       {head + "[[runtime]]\nname = \"a\"\nagent = \"--yolo\"\n", "must not start with a dash"},
		"model with space":   {entry("model = \"a b\"\n"), "must not hold a space"},
		"finish typo":        {"finish_timeout = \"10\"\n" + entry(""), `"finish_timeout" is "10", and must be a time with its unit`},
		"finish below 0":     {"finish_timeout = \"-1s\"\n" + entry(""), `"finish_timeout" is "-1s", and must not be below 0`},
		"turn typo":          {entry("turn_timeout = \"soon\"\n"), `runtime "a": "turn_timeout" is "soon", and must be a time with its unit`},
		"turn below 0":       {entry("turn_timeout = \"-2h\"\n"), `runtime "a": "turn_timeout" is "-2h", and must not be below 0`},
		"disk path alone":    {"disk_path = \"/x\"\n" + entry(""), `"disk_path" needs "disk_min_free"`},
		"disk size alone":    {"disk_min_free = \"5GiB\"\n" + entry(""), `"disk_min_free" needs "disk_path"`},
		"disk size typo":     {"disk_path = \"/x\"\ndisk_min_free = \"5GB\"\n" + entry(""), `"disk_min_free" is "5GB", and must be a whole number with one of the units`},
		"disk size empty":    {"disk_path = \"/x\"\ndisk_min_free = \"\"\n" + entry(""), `"disk_min_free" is ""`},
		"disk size 0":        {"disk_path = \"/x\"\ndisk_min_free = \"0GiB\"\n" + entry(""), "must be more than 0"},
		"not TOML":           {"botcore = \n", "botcore"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(tc.text)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error with %q", err, tc.want)
			}
		})
	}
}

// Every problem is reported, so that one run of the runner shows them all.
func TestAllProblemsAtOnce(t *testing.T) {
	_, err := Parse("[[runtime]]\nname = \"a\"\njournal = true\non_interrupt = \"stop\"\nsnapshot = \"turn\"\n")
	for _, want := range []string{`"botcore" is missing`, `"agent" is missing`, `"on_interrupt" has no meaning`, "allow_older_files"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, want it to mention %q", err, want)
		}
	}
}

func TestLoad(t *testing.T) {
	file := filepath.Join(t.TempDir(), "botcore-awman.toml")
	if _, err := Load(file); err == nil {
		t.Error("a missing file was read")
	}
	if err := os.WriteFile(file, []byte("nonsense = 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(file); err == nil || !strings.Contains(err.Error(), file) {
		t.Errorf("got %v, want an error that names the file", err)
	}
	if err := os.WriteFile(file, []byte(whole), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(file); err != nil {
		t.Error(err)
	}
}

func TestAllows(t *testing.T) {
	limited := Runtime{Repos: []string{"https://github.com/acme/*", "git@github.com:acme/tools"}}
	for repo, want := range map[string]bool{
		"https://github.com/acme/app":         true,
		"git@github.com:acme/tools":           true,
		"https://github.com/acme/app/extra":   false, // * is one part of a path
		"https://github.com/other/app":        false,
		"https://github.com/acme/..":          false,
		"https://github.com/acme/../other":    false,
		"https://github.com/acme/app?x=1":     false,
		"https://github.com/acme/..%2fother":  false,
		"https://github.com/acme/%2e%2e/x":    false,
		"https://github.com/acme/a%20b":       false,
		"https://github.com/acme/app#frag":    false,
		"https://github.com/acme/a b":         false,
		"https://github.com/acme/a\nb":        false,
		"https://user:pw@github.com/acme/app": false,
		"--upload-pack=touch /tmp/x":          false,
		"":                                    false,
	} {
		if got := limited.Allows(repo); got != want {
			t.Errorf("Allows(%q) = %v, want %v", repo, got, want)
		}
	}
	open := Runtime{}
	for repo, want := range map[string]bool{
		"https://example.com/any/repo":     true,
		"ssh://git@example.com/any/repo":   true,
		"-oProxyCommand=x":                 false,
		"https://example.com/any/../repo":  false,
		"https://token@example.com/a/repo": false,
		"":                                 false,
	} {
		if got := open.Allows(repo); got != want {
			t.Errorf("without a list, Allows(%q) = %v, want %v", repo, got, want)
		}
	}
}
