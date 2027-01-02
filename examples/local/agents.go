package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/sdk/acp"
	botcoreruntime "github.com/prettysmartdev/botcore/sdk/runtime"
)

// The oldest Node that the adapters run on, and the oldest aw that has the
// components of aw.toml.
var (
	oldestNode = []int{22}
	oldestAw   = []int{0, 3, 0}
)

// offer is one agent as the runner has it: its runtime, or why it has none.
type offer struct {
	name string
	rt   botcoreruntime.Runtime
	// missing says why the agent can't run, and what to do about it.
	missing string
	// notes say what may still be in its way. Nothing here can tell without a call
	// to the model.
	notes []string
	// warning is there if the agent doesn't ask about every change.
	warning string
}

// in is the offer with the mode that the agent starts in.
func (o offer) in(s start) offer {
	if o.missing == "" {
		o.missing, o.warning = s.off, s.warning
	}
	return o
}

// offers looks at what each agent needs, says to w what it found, and returns the
// agents that can run. One that can't doesn't stop the others.
func offers(w io.Writer) ([]botcoreruntime.Runtime, error) {
	root, err := filepath.Abs("work") // each thread has a directory of its own in there
	if err != nil {
		return nil, err
	}
	claude, err := claudeStart()
	if err != nil {
		return nil, err
	}
	codex, err := codexStart()
	if err != nil {
		return nil, err
	}
	plain, err := awStart()
	if err != nil {
		return nil, err
	}
	all := []offer{
		adapter("claude", "CLAUDE_COMMAND", "node_modules/.bin/claude-agent-acp", claudeDir{acp.Dir{Root: filepath.Join(root, "claude")}, claude.id}, claude.session, nil, claudeNotes).in(claude),
		adapter("codex", "CODEX_COMMAND", "node_modules/.bin/codex-acp", acp.Dir{Root: filepath.Join(root, "codex")}, "", []string{"INITIAL_AGENT_MODE=" + codex.id}, codexNotes).in(codex),
		aw(root, plain.id).in(plain),
	}
	var ready []botcoreruntime.Runtime
	fmt.Fprintln(w, "The agents:")
	for _, o := range all {
		if o.missing != "" {
			fmt.Fprintf(w, "  %-7s off    %s\n", o.name, o.missing)
			continue
		}
		fmt.Fprintf(w, "  %-7s ready\n", o.name)
		if o.warning != "" {
			fmt.Fprintf(w, "  %-7s WARNING %s\n", "", o.warning)
		}
		for _, n := range o.notes {
			fmt.Fprintf(w, "  %-7s note   %s\n", "", n)
		}
		ready = append(ready, o.rt)
	}
	return ready, nil
}

var errNoAgent = errors.New("no agent can run. The list above says what each one misses")

// serve runs the runner for the agents that are ready.
func serve(ctx context.Context, url, token string, ready []botcoreruntime.Runtime) error {
	if len(ready) == 0 {
		return errNoAgent
	}
	return botcoreruntime.Run(ctx, botcoreruntime.Config{URL: url, Token: token, Runtimes: ready})
}

// adapter is Claude Code or Codex, behind its adapter for the Agent Client
// Protocol. The variable named by env has another command, for a test or an
// adapter that is installed elsewhere.
func adapter(name, env, installed string, work acp.Workspace, mode string, more []string, notes func() []string) offer {
	o := offer{name: name}
	words := strings.Fields(cmp.Or(os.Getenv(env), installed))
	if os.Getenv(env) == "" {
		if o.missing = node(); o.missing != "" {
			return o
		}
	}
	command, err := filepath.Abs(words[0]) // the agent starts in another directory
	if err != nil {
		o.missing = err.Error()
		return o
	}
	if _, err := os.Stat(command); err != nil {
		o.missing = fmt.Sprintf(`its adapter isn't installed (%s). "npm ci" in this directory installs it, and says why if it can't`, words[0])
		return o
	}
	words[0] = command
	rt, err := acp.New(acp.Config{Name: name, Command: words, Env: append(withoutBotcore(), more...), Workspace: work, Mode: mode})
	if err != nil {
		o.missing = err.Error()
		return o
	}
	o.rt = rt
	if os.Getenv(env) == "" {
		o.notes = notes()
	}
	return o
}

// node says what is wrong with Node, if something is.
func node() string {
	const fix = "Install Node 22 or newer (https://nodejs.org, or \"brew install node\"), and start again"
	v, err := version("node")
	if err != nil {
		return "Node is not on the PATH. " + fix
	}
	if slices.Compare(v, oldestNode) < 0 {
		return fmt.Sprintf("Node %s is too old. %s", dotted(v), fix)
	}
	return ""
}

// aw is the agent of aw.toml, which "aw -s" runs.
func aw(root, approval string) offer {
	const install = "Install aw 0.3.0 or newer: curl --proto '=https' --tlsv1.2 -fsSL https://prettysmart.dev/install/aw.sh | sh"
	o := offer{name: "aw"}
	name := cmp.Or(os.Getenv("AW_COMMAND"), "aw")
	command, err := exec.LookPath(name)
	if err != nil {
		o.missing = "aw is not on the PATH. " + install
		return o
	}
	if command, err = filepath.Abs(command); err != nil { // it starts in another directory
		o.missing = err.Error()
		return o
	}
	v, err := version(command)
	if err != nil {
		o.missing = fmt.Sprintf("%s doesn't say its version: %v. %s", name, err, install)
		return o
	}
	if slices.Compare(v, oldestAw) < 0 {
		o.missing = fmt.Sprintf("aw %s is too old. %s", dotted(v), install)
		return o
	}
	if os.Getenv("AW_ANTHROPIC_API_KEY") == "" {
		o.missing = "AW_ANTHROPIC_API_KEY is not set. Give aw a key of its own from https://console.anthropic.com: export AW_ANTHROPIC_API_KEY=..., then start again"
		return o
	}
	manifest, err := filepath.Abs("aw.toml")
	if err != nil {
		o.missing = err.Error()
		return o
	}
	o.rt = awRuntime{command, manifest, filepath.Join(root, "aw"), approval}
	return o
}

// claudeDir is a directory for each thread, with the mode in which Claude Code starts
// there. Without a setting, its adapter starts in the mode "auto", where a model decides
// in place of you. A setting of the directory wins over the one in your home.
type claudeDir struct {
	acp.Dir
	// mode is empty to leave the choice to the settings in the home.
	mode string
}

func (w claudeDir) Open(ctx context.Context, th botcoreruntime.Thread) (acp.Place, error) {
	p, err := w.Dir.Open(ctx, th)
	if err != nil {
		return p, err
	}
	dir := filepath.Join(p.Dir, ".claude")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return p, err
	}
	return p, setMode(filepath.Join(dir, "settings.local.json"), w.mode)
}

// setMode sets the mode in Claude Code's settings of a directory, or takes it out if
// mode is empty, and keeps the rest: the adapter stores there what the person answered
// with "always allow". A file that is no JSON object is replaced.
func setMode(file, mode string) error {
	settings := map[string]json.RawMessage{}
	old, err := os.ReadFile(file)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err != nil && mode == "" {
		return nil
	}
	if json.Unmarshal(old, &settings) != nil || settings == nil {
		settings = map[string]json.RawMessage{}
	}
	permissions := map[string]json.RawMessage{}
	if json.Unmarshal(settings["permissions"], &permissions) != nil || permissions == nil {
		permissions = map[string]json.RawMessage{}
	}
	if mode == "" {
		delete(permissions, "defaultMode")
	} else if permissions["defaultMode"], err = json.Marshal(mode); err != nil {
		return err
	}
	if settings["permissions"], err = json.Marshal(permissions); err != nil {
		return err
	}
	data, err := json.MarshalIndent(settings, "", "  ")
	if err != nil {
		return err
	}
	if bytes.Equal(bytes.TrimSpace(old), data) {
		return nil
	}
	// Written beside it and moved, so that the adapter never reads half a file.
	next := file + ".next"
	if err := os.WriteFile(next, append(data, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(next, file)
}

// claudeNotes says what may keep Claude Code from its login. A login is in a file,
// or on macOS in the keychain.
func claudeNotes() []string {
	if os.Getenv("ANTHROPIC_API_KEY") != "" {
		return []string{"ANTHROPIC_API_KEY is set, so Claude Code bills that key in place of your login. Unset it to use the login"}
	}
	home, _ := os.UserHomeDir()
	file := filepath.Join(cmp.Or(os.Getenv("CLAUDE_CONFIG_DIR"), filepath.Join(home, ".claude")), ".credentials.json")
	if os.Getenv("CLAUDE_CODE_OAUTH_TOKEN") != "" || exists(file) {
		return nil
	}
	// Only whether there is an entry: this reads no secret, and asks nothing.
	if runtime.GOOS == "darwin" && exec.Command("security", "find-generic-password", "-s", "Claude Code-credentials").Run() == nil {
		return nil
	}
	return []string{`no login of Claude Code was found. If a turn fails for that, log in once: run "claude" and then /login (https://claude.com/claude-code)`}
}

// codexNotes says what may keep Codex from its login.
func codexNotes() []string {
	home, _ := os.UserHomeDir()
	file := filepath.Join(cmp.Or(os.Getenv("CODEX_HOME"), filepath.Join(home, ".codex")), "auth.json")
	if exists(file) {
		return nil
	}
	// The adapter uses a key only after a login with it.
	return []string{`no login of Codex was found. If a turn fails for that, log in once, in this directory: npx codex login. Or with a key: printenv OPENAI_API_KEY | npx codex login --with-api-key`}
}

func exists(file string) bool {
	_, err := os.Stat(file)
	return err == nil
}

var numbers = regexp.MustCompile(`(\d+)\.(\d+)(?:\.(\d+))?`)

// version asks a program for its version, which is the first one in what
// "--version" prints: "v22.3.0" is 22, 3, 0.
func version(program string) ([]int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	asked := exec.CommandContext(ctx, program, "--version")
	asked.Env = withoutBotcore()
	out, err := asked.Output()
	if err != nil {
		return nil, err
	}
	m := numbers.FindStringSubmatch(string(out))
	if m == nil {
		return nil, fmt.Errorf("no version in %q", strings.TrimSpace(string(out)))
	}
	var v []int
	for _, part := range m[1:] {
		n, _ := strconv.Atoi(part) // a part that is left out is 0
		v = append(v, n)
	}
	return v, nil
}

func dotted(v []int) string {
	parts := make([]string, len(v))
	for i, n := range v {
		parts[i] = strconv.Itoa(n)
	}
	return strings.Join(parts, ".")
}
