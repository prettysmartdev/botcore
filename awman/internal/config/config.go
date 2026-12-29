// Package config reads botcore-awman.toml, the file that says which botcore the
// runner works for and which runtimes it offers.
package config

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/BurntSushi/toml"
)

// When a snapshot of the files is taken, for Runtime.Snapshot.
const (
	SnapshotTurn = "turn"
	SnapshotCall = "call"
)

// What an interrupted turn does, for Runtime.OnInterrupt.
const (
	// Stop fails the turn. The next one goes on in the same conversation and
	// workspace.
	Stop = "stop"
	// Continue and Rerun can repeat an outside action. They are not built yet.
	Continue = "continue"
	Rerun    = "rerun"
)

// What repeating a tool call does, for Runtime.Effects.
const (
	// Pure: the tool only reads.
	Pure = "pure"
	// Idempotent: a second call with the same arguments changes nothing more.
	Idempotent = "idempotent"
	// Once: a call that was cut off is not made again.
	Once = "once"
)

// DefaultJournalPort is where the journal listens if the file doesn't say.
const DefaultJournalPort = 7071

// JournalAgent is awman's name for the only agent that speaks the journal's
// protocol.
const JournalAgent = "aw"

// DefaultMaxThreads is how many threads a runner holds if the file doesn't say.
const DefaultMaxThreads = 8

// Config is the whole file.
type Config struct {
	// Botcore is botcore's URL. The token is not in the file: it comes from the
	// environment.
	Botcore string `toml:"botcore"`
	// Socket is the path of the awman daemon's socket. Empty means awman's own
	// default.
	Socket string `toml:"awman_socket"`
	// MaxThreads is how many threads the runner holds at once.
	MaxThreads int `toml:"max_threads"`
	// JournalPort is the port on which the runner serves the journal to the
	// agents in awman's sandboxes. It is fixed because aw takes the journal's
	// address from its manifest and not from its environment, so the operator
	// writes the same port there.
	JournalPort int `toml:"journal_port"`
	// FinishTimeout is how long running turns may go on after the runner was told
	// to stop. Without it, they are stopped at once.
	FinishTimeout time.Duration `toml:"-"`
	// DiskPath is in the file system that is watched, and DiskMinFree how many
	// bytes have to be free there. With less, the runner takes no threads. Both
	// are set, or neither.
	DiskPath    string `toml:"disk_path"`
	DiskMinFree uint64 `toml:"-"`
	// Runtimes become one botcore runtime each.
	Runtimes []Runtime `toml:"runtime"`

	// What the file has for the settings that Parse reads itself.
	FinishTimeoutText string `toml:"finish_timeout"`
	DiskMinFreeText   string `toml:"disk_min_free"`
}

// Runtime is one [[runtime]] entry.
type Runtime struct {
	// Name is what threads and bots refer to the runtime by.
	Name string `toml:"name"`
	// Agent is awman's name for the agent, and Model the model it is started
	// with. An empty Model leaves the choice to the agent.
	Agent string `toml:"agent"`
	Model string `toml:"model"`
	// OnInterrupt is Stop, Continue or Rerun. Parse sets it to Stop if the file
	// leaves it out. With a journal it is empty, and the turn is run again.
	OnInterrupt string `toml:"on_interrupt"`
	// Journal has the runner store each model and tool call of the agent, so
	// that an interrupted turn runs again and gets the finished ones back.
	Journal bool `toml:"journal"`
	// Manifest is the name of the aw manifest on awman's machine that the agent
	// uses, without ".toml": the one in manifests/ of aw's home, which aw trusts. It has to be given with a journal, because otherwise the
	// repository's own aw.toml would win, which need not name the journal.
	Manifest string `toml:"manifest"`
	// Effects says what repeating a call does, by the name of the tool: "pure",
	// "idempotent" or "once". It counts instead of what the tool declares.
	Effects map[string]string `toml:"effects"`
	// Snapshot says when awman takes a snapshot of the thread's files: "turn",
	// at the end of a turn whose work is not on the thread's branch, or
	// "call", after each of the agent's tool calls. "call" needs the journal.
	// If the file doesn't have it, Parse sets it to "call" with a journal and
	// to "turn" without one.
	Snapshot string `toml:"snapshot"`
	// AllowOlderFiles allows a journal with snapshots of "turn" only. A turn
	// that runs again on another machine then gets back its stored calls, but
	// the files from before them.
	AllowOlderFiles bool `toml:"allow_older_files"`
	// Repos are the repositories that a thread of this runtime may name, as
	// patterns in which * stands for one part of a path. With none, any
	// repository is allowed.
	Repos []string `toml:"repos"`
	// TurnTimeout is how long a turn may run. After that the runner stops the
	// agent and the turn fails. 0 is no limit. It is for a sandbox that hangs,
	// which awman doesn't notice, and it stops a turn that really works for that
	// long just the same.
	TurnTimeout time.Duration `toml:"-"`
	// TurnTimeoutText is what the file has for it.
	TurnTimeoutText string `toml:"turn_timeout"`
}

// Load reads and checks the file at the given path.
func Load(file string) (*Config, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	c, err := Parse(string(data))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	return c, nil
}

// Parse reads and checks the text of a file. It reports every problem that it
// finds, not only the first.
func Parse(text string) (*Config, error) {
	var c Config
	meta, err := toml.Decode(text, &c)
	if err != nil {
		return nil, err
	}
	var problems []error
	bad := func(format string, args ...any) { problems = append(problems, fmt.Errorf(format, args...)) }
	// A key that nobody reads is most often a typo of one that matters, such as
	// on_interrupt.
	for _, k := range meta.Undecoded() {
		bad("unknown setting %q", k.String())
	}
	if c.Botcore == "" {
		bad(`"botcore" is missing: it is the URL of botcore`)
	}
	switch {
	case c.MaxThreads < 0:
		bad(`"max_threads" is %d, and must be 1 or more`, c.MaxThreads)
	case c.MaxThreads == 0:
		c.MaxThreads = DefaultMaxThreads
	}
	switch {
	case !meta.IsDefined("journal_port"):
		c.JournalPort = DefaultJournalPort
	case c.JournalPort < 1 || c.JournalPort > 65535:
		bad(`"journal_port" is %d, and must be from 1 to 65535: aw's manifest has to name it`, c.JournalPort)
	}
	if c.FinishTimeout, err = duration(c.FinishTimeoutText); err != nil {
		bad(`"finish_timeout" %w`, err)
	}
	disk(&c, meta.IsDefined("disk_min_free"), bad)
	if len(c.Runtimes) == 0 {
		bad("there is no [[runtime]] entry, so the runner would have nothing to offer")
	}
	seen := map[string]bool{}
	for i := range c.Runtimes {
		r := &c.Runtimes[i]
		what := fmt.Sprintf("runtime %d", i+1)
		switch {
		case r.Name == "":
			bad(`%s: "name" is missing`, what)
		case seen[r.Name]:
			bad("%s: there is another runtime with the name %q", what, r.Name)
		default:
			seen[r.Name] = true
			what = fmt.Sprintf("runtime %q", r.Name)
		}
		if r.Agent == "" {
			bad(`%s: "agent" is missing: it is awman's name for the agent to run`, what)
		}
		if err := plain(r.Agent); err != nil {
			bad(`%s: "agent" %w`, what, err)
		}
		if err := plain(r.Model); err != nil {
			bad(`%s: "model" %w`, what, err)
		}
		interrupts(r, what, bad)
		snapshots(r, what, bad)
		journal(r, what, bad)
		if r.TurnTimeout, err = duration(r.TurnTimeoutText); err != nil {
			bad(`%s: "turn_timeout" %w`, what, err)
		}
		for _, p := range r.Repos {
			if _, err := path.Match(p, ""); err != nil || p == "" {
				bad("%s: the pattern %q in \"repos\" can't be read", what, p)
			}
		}
	}
	if len(problems) > 0 {
		return nil, errors.Join(problems...)
	}
	return &c, nil
}

// duration reads a time such as "90s" or "2h". Without one it is 0.
func duration(text string) (time.Duration, error) {
	if text == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(text)
	switch {
	case err != nil:
		return 0, fmt.Errorf(`is %q, and must be a time with its unit, such as "90s", "10m" or "2h"`, text)
	case d < 0:
		return 0, fmt.Errorf("is %q, and must not be below 0", text)
	}
	return d, nil
}

// disk checks what says how much space has to be free.
func disk(c *Config, limited bool, bad func(string, ...any)) {
	switch {
	case limited && c.DiskPath == "":
		bad(`"disk_min_free" needs "disk_path", which says where the space has to be`)
	case !limited && c.DiskPath != "":
		bad(`"disk_path" needs "disk_min_free", which says how much has to be free there`)
	}
	if !limited {
		return
	}
	var err error
	if c.DiskMinFree, err = size(c.DiskMinFreeText); err != nil {
		bad(`"disk_min_free" %w`, err)
	}
}

// sizes is what a size looks like, and units what its units are worth.
var (
	sizes = regexp.MustCompile(`^([0-9]+) ?([KMGT]i)B?$`)
	units = map[string]uint64{"Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40}
)

// size reads a number of bytes such as "5GiB" or "500Mi".
func size(text string) (uint64, error) {
	m := sizes.FindStringSubmatch(text)
	if m == nil {
		return 0, fmt.Errorf(`is %q, and must be a whole number with one of the units KiB, MiB, GiB and TiB, such as "5GiB"`, text)
	}
	n, err := strconv.ParseUint(m[1], 10, 64)
	unit := units[m[2]]
	switch {
	case n == 0 && err == nil:
		return 0, fmt.Errorf("is %q, and must be more than 0; leave it out to check nothing", text)
	// An eighth of what fits, so that nothing that is reckoned with it overflows.
	case err != nil || n > 1<<61/unit:
		return 0, fmt.Errorf("is %q, which is more than any disk has", text)
	}
	return n * unit, nil
}

// interrupts checks on_interrupt and sets its default.
func interrupts(r *Runtime, what string, bad func(string, ...any)) {
	switch r.OnInterrupt {
	case "":
		if !r.Journal {
			r.OnInterrupt = Stop
		}
	case Stop, Continue, Rerun:
		switch {
		case r.Journal:
			bad(`%s: "on_interrupt" has no meaning with journal = true: an interrupted turn always runs again and gets its finished calls from the journal; take "on_interrupt" out`, what)
		case r.OnInterrupt != Stop:
			bad(`%s: on_interrupt = %q is not built yet; only "stop" is, which is also the default`, what, r.OnInterrupt)
		}
	default:
		bad(`%s: on_interrupt = %q is not one of "stop", "continue" and "rerun"`, what, r.OnInterrupt)
	}
}

// snapshots checks snapshot and sets its default.
func snapshots(r *Runtime, what string, bad func(string, ...any)) {
	switch r.Snapshot {
	case "":
		r.Snapshot = SnapshotTurn
		if r.Journal {
			r.Snapshot = SnapshotCall
		}
	case SnapshotTurn:
		if r.Journal && !r.AllowOlderFiles {
			bad(`%s: snapshot = "turn" with journal = true would run a turn again on another machine with older files than its stored calls left; use "call", or set allow_older_files = true to accept that`, what)
		}
	case SnapshotCall:
		if !r.Journal {
			bad(`%s: snapshot = "call" needs the journal, which knows when a call ends: set journal = true, or use "turn", which is the default without it`, what)
		}
	default:
		bad(`%s: snapshot = %q is not one of "turn" and "call"`, what, r.Snapshot)
	}
}

// manifestName is what awman takes as the name of a manifest.
var manifestName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// journal checks what belongs to a journal.
func journal(r *Runtime, what string, bad func(string, ...any)) {
	if r.Journal {
		// Any other agent would do all of its work again when the turn runs
		// again.
		if r.Agent != "" && r.Agent != JournalAgent {
			bad(`%s: journal = true works only with agent = %q, and not with %q: no other agent asks the journal before it does something`, what, JournalAgent, r.Agent)
		}
		switch {
		case r.Manifest == "":
			bad(`%s: "manifest" is missing: journal = true needs the name of the aw manifest on awman's machine that names the journal`, what)
		case strings.HasSuffix(r.Manifest, ".toml") && !strings.Contains(r.Manifest, "/"):
			bad(`%s: "manifest" is %q, and must be the name without ".toml": aw takes it for a path otherwise, and runs no manifest that it got as a path before somebody has approved it`, what, r.Manifest)
		case !manifestName.MatchString(r.Manifest):
			bad(`%s: "manifest" is %q, and must be a plain name, not a path: awman takes up to 64 small letters, digits, "-" and "_", and a letter or a digit first`, what, r.Manifest)
		}
	} else {
		if r.Manifest != "" {
			bad(`%s: "manifest" has a meaning only with journal = true`, what)
		}
		if len(r.Effects) > 0 {
			bad(`%s: "effects" has a meaning only with journal = true`, what)
		}
		if r.AllowOlderFiles {
			bad(`%s: "allow_older_files" has a meaning only with journal = true`, what)
		}
	}
	for _, tool := range slices.Sorted(maps.Keys(r.Effects)) {
		switch effect := r.Effects[tool]; {
		case tool == "":
			bad(`%s: "effects" has a tool without a name`, what)
		case effect != Pure && effect != Idempotent && effect != Once:
			bad(`%s: the effect of the tool %q in "effects" is %q, and must be "pure", "idempotent" or "once"`, what, tool, effect)
		}
	}
}

// plain refuses a value that could be read as an option or that holds what no
// name has. The values end up as arguments of the agent's command.
func plain(v string) error {
	if strings.HasPrefix(v, "-") {
		return errors.New("must not start with a dash")
	}
	if strings.ContainsFunc(v, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return errors.New("must not hold a space or a control character")
	}
	return nil
}

// Allows reports whether a thread of the runtime may work on the repository.
// The comparison is on the text as it is, so a pattern has to be written in the
// form that threads use.
func (r Runtime) Allows(repo string) bool {
	if CheckRepo(repo) != nil {
		return false
	}
	if len(r.Repos) == 0 {
		return true
	}
	for _, p := range r.Repos {
		if ok, _ := path.Match(p, repo); ok {
			return true
		}
	}
	return false
}

// CheckRepo refuses a repository's address that could mean something else to
// Git than it says: an option, a path that climbs, or a login of its own.
func CheckRepo(repo string) error {
	switch {
	case repo == "":
		return errors.New("it is empty")
	case strings.HasPrefix(repo, "-"):
		return errors.New("it starts with a dash")
	case strings.ContainsFunc(repo, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }):
		return errors.New("it holds a space or a control character")
	case strings.ContainsAny(repo, "?#\\%"):
		return errors.New("it holds one of ? # \\ %")
	}
	rest := repo
	if i := strings.Index(repo, "://"); i >= 0 {
		rest = repo[i+3:]
		host, _, _ := strings.Cut(rest, "/")
		if strings.Contains(host, "@") && !strings.HasPrefix(repo, "ssh://") {
			return errors.New("it holds a login")
		}
	}
	for _, part := range strings.Split(rest, "/")[1:] {
		if part == "." || part == ".." {
			return errors.New("its path climbs")
		}
	}
	return nil
}
