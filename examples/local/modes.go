package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// The modes are those of awman: "ask" has the person decide about every change, "plan"
// changes nothing, "auto" changes without a question what the harness holds for safe,
// and "yolo" asks nothing. AGENT_MODE sets one for all agents, and CLAUDE_MODE,
// CODEX_MODE and AW_MODE for one of them. A variable wins over the harness's own
// settings. Without one, those settings decide, and an agent that has none asks.
var modes = []string{"ask", "plan", "auto", "yolo"}

// start is how an agent starts.
type start struct {
	// id is the mode as the harness calls it. Empty leaves the choice to the
	// harness's own settings.
	id string
	// warning is there if the agent doesn't ask about every change.
	warning string
	// off says why the agent can't start in the mode that was asked for. It then
	// doesn't run: never in another mode than that one.
	off string
}

// chosen is the mode that a variable names for the agent, and the variable.
func chosen(agent string) (mode, from string, err error) {
	for _, name := range []string{strings.ToUpper(agent) + "_MODE", "AGENT_MODE"} {
		mode := os.Getenv(name)
		if mode == "" {
			continue
		}
		for _, m := range modes {
			if mode == m {
				return mode, name, nil
			}
		}
		return "", "", fmt.Errorf("%s is %q. The modes are %s", name, mode, strings.Join(modes, ", "))
	}
	return "", "", nil
}

// warn is the line about an agent that doesn't ask about every change: what it does,
// where that was set, and how to change it.
func warn(agent, id, does, from, change string) string {
	return fmt.Sprintf("%s runs in %q: %s. Set by %s. %s", agent, id, does, from, change)
}

// claudeDoes says what Claude Code does without a question in the modes that don't ask
// about every change. The others, "default" and "plan", aren't here.
var claudeDoes = map[string]string{
	"auto":              "a model decides what it changes and runs, and you are not asked",
	"acceptEdits":       "it changes files without asking",
	"dontAsk":           "it asks nothing, and does only what your settings allow",
	"bypassPermissions": "it changes files and runs commands, and nothing is asked",
}

// claudeStart is the mode of Claude Code. Its adapter reads permissions.defaultMode
// from the settings of the thread's directory, which win over those in the home, and
// takes "bypassPermissions" only from the home.
func claudeStart() (start, error) {
	mode, from, err := chosen("claude")
	if err != nil {
		return start{}, err
	}
	file := claudeSettings()
	own := claudeMode(file)
	field := "permissions.defaultMode in " + file
	ask := "Start with CLAUDE_MODE=ask to be asked"
	switch mode {
	case "":
		if own == "" {
			return start{id: "default"}, nil
		}
		if does := claudeDoes[own]; does != "" {
			return start{warning: warn("claude", own, does, field, "Change it there, or start with CLAUDE_MODE=ask")}, nil
		}
		return start{}, nil
	case "ask":
		return start{id: "default"}, nil
	case "plan":
		return start{id: "plan"}, nil
	case "auto":
		return start{id: "auto", warning: warn("claude", "auto", claudeDoes["auto"], from, ask)}, nil
	}
	const id = "bypassPermissions"
	if own != id {
		return start{off: fmt.Sprintf(`%s=yolo: Claude Code's adapter takes that mode only from your own settings. Set permissions.defaultMode to %q in %s, or choose ask, plan or auto`, from, id, file)}, nil
	}
	if os.Geteuid() == 0 && os.Getenv("IS_SANDBOX") == "" {
		return start{off: from + "=yolo: Claude Code doesn't have that mode for root. Choose ask, plan or auto"}, nil
	}
	return start{warning: warn("claude", id, claudeDoes[id], from+" and "+field, ask)}, nil
}

// claudeSettings is the file of the person's own settings of Claude Code.
func claudeSettings() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(cmp.Or(os.Getenv("CLAUDE_CONFIG_DIR"), filepath.Join(home, ".claude")), "settings.json")
}

// claudeMode is the mode that the person's own settings name, as the adapter reads
// it. Empty if they name none that it knows: it then starts in "auto" by itself.
func claudeMode(file string) string {
	var settings struct {
		Permissions struct {
			DefaultMode string `json:"defaultMode"`
		} `json:"permissions"`
	}
	data, err := os.ReadFile(file)
	if err != nil || json.Unmarshal(data, &settings) != nil {
		return ""
	}
	return map[string]string{"auto": "auto", "default": "default", "manual": "default", "acceptedits": "acceptEdits", "dontask": "dontAsk",
		"plan": "plan", "bypasspermissions": "bypassPermissions", "bypass": "bypassPermissions"}[strings.ToLower(strings.TrimSpace(settings.Permissions.DefaultMode))]
}

// codexStart is the mode of Codex, which its adapter takes from INITIAL_AGENT_MODE.
// Without a variable, Codex asks: the adapter's own start is "agent". "ask" and "plan"
// are the same mode here, in which Codex's sandbox can read and not change.
func codexStart() (start, error) {
	mode, from, err := chosen("codex")
	if err != nil {
		return start{}, err
	}
	id := map[string]string{"ask": "read-only", "plan": "read-only", "auto": "workspace-write", "yolo": "agent-full-access"}[mode]
	if mode == "" {
		id, from = cmp.Or(os.Getenv("INITIAL_AGENT_MODE"), "read-only"), "INITIAL_AGENT_MODE"
	}
	does, known := map[string]string{
		"read-only":         "",
		"workspace-write":   "it changes files in its thread's directory without asking",
		"agent":             "it changes files in its thread's directory without asking, and a model decides about the rest",
		"agent-full-access": "it changes files, runs commands and uses the network, and nothing is asked",
	}[id]
	if !known {
		does = "it may not ask: the runner can't tell what this mode allows"
	}
	s := start{id: id}
	if does != "" {
		s.warning = warn("codex", id, does, from, "Start with CODEX_MODE=ask to be asked")
	}
	return s, nil
}

// awStart is the mode of aw, which asks about every tool call and has no other mode
// for "aw -s".
func awStart() (start, error) {
	mode, from, err := chosen("aw")
	if err != nil || mode == "" || mode == "ask" {
		return start{}, err
	}
	return start{off: fmt.Sprintf("%s=%s: aw has only the mode ask, in which it asks about every tool call. Start with AW_MODE=ask", from, mode)}, nil
}
