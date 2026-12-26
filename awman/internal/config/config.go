// Package config reads botcore-awman.toml, the file that says which botcore the
// runner works for and which runtimes it offers.
package config

import (
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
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
	// Runtimes become one botcore runtime each.
	Runtimes []Runtime `toml:"runtime"`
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
	// leaves it out.
	OnInterrupt string `toml:"on_interrupt"`
	// Journal has the agent's calls replayed one by one. It is not built yet.
	Journal bool `toml:"journal"`
	// Snapshot says when awman takes a snapshot of the thread's files: "turn",
	// at the end of a turn whose work is not on the thread's branch, or
	// "call", after each of the agent's tool calls. Parse sets it to "turn" if
	// the file doesn't have it. "call" needs the journal, so it is not built
	// yet.
	Snapshot string `toml:"snapshot"`
	// Repos are the repositories that a thread of this runtime may name, as
	// patterns in which * stands for one part of a path. With none, any
	// repository is allowed.
	Repos []string `toml:"repos"`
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
		switch r.OnInterrupt {
		case "":
			r.OnInterrupt = Stop
		case Stop:
		case Continue, Rerun:
			bad(`%s: on_interrupt = %q is not built yet; only "stop" is, which is also the default`, what, r.OnInterrupt)
		default:
			bad(`%s: on_interrupt = %q is not one of "stop", "continue" and "rerun"`, what, r.OnInterrupt)
		}
		switch r.Snapshot {
		case "":
			r.Snapshot = SnapshotTurn
		case SnapshotTurn:
		case SnapshotCall:
			bad(`%s: snapshot = %q needs the journal, which is not built yet; only "turn" is, which is also the default`, what, r.Snapshot)
		default:
			bad(`%s: snapshot = %q is not one of "turn" and "call"`, what, r.Snapshot)
		}
		if r.Journal {
			bad("%s: journal = true is not built yet", what)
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
