package daemontest

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// options are what awman reads from the arguments of "exec prompt".
type options struct {
	agent, model, profile, resume, automation, prompt string
	// overlays are the names of the variables that the overlays ask for, each
	// with a space after it.
	overlays string
	yolo     bool
}

var envOverlay = regexp.MustCompile(`^env\(([A-Za-z_][A-Za-z0-9_]*)\)$`)

// parse reads arguments by awman's rules. After "--" nothing is an option, an
// option has its value behind "=" or in the next argument, and --automation
// takes one only behind "=". A prompt that as a whole reads as an option is
// refused all the same.
func parse(args []string) (options, error) {
	var o options
	values := map[string]*string{
		"agent": &o.agent, "model": &o.model, "settings-profile": &o.profile, "agent-session": &o.resume,
	}
	var prompts []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			prompts = append(prompts, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(a, "-") {
			prompts = append(prompts, a)
			continue
		}
		name, value, joined := strings.Cut(strings.TrimPrefix(a, "--"), "=")
		into := values[name]
		switch {
		case a == "--yolo":
			o.yolo = true
			continue
		case name == "automation":
			if !joined {
				value = "auto"
			}
			if !slices.Contains([]string{"auto", "require_full"}, value) {
				return o, fmt.Errorf("invalid value for --automation: %s", value)
			}
			o.automation = value
			continue
		case into == nil && name != "overlay":
			return o, fmt.Errorf("unknown flag '%s' for command `exec prompt`", a)
		case !joined:
			if i++; i == len(args) {
				return o, fmt.Errorf("the flag '%s' needs a value", a)
			}
			value = args[i]
		}
		if name == "overlay" {
			variable := envOverlay.FindStringSubmatch(value)
			if variable == nil {
				return o, fmt.Errorf("the stand-in only has overlays of one env(NAME), not %q", value)
			}
			o.overlays += variable[1] + " "
			continue
		}
		*into = value
	}
	switch {
	case len(prompts) != 1:
		return o, fmt.Errorf("exec prompt takes one prompt, not %d", len(prompts))
	case o.automation != "" && o.profile == "":
		return o, fmt.Errorf("--automation requires --settings-profile")
	case o.resume != "" && o.profile == "":
		return o, fmt.Errorf("--agent-session requires --settings-profile")
	}
	o.prompt = prompts[0]
	if readsAsOption(o.prompt) {
		return o, fmt.Errorf("`%s` appears after prompt text", o.prompt)
	}
	return o, nil
}

// readsAsOption knows some of the options that awman does.
func readsAsOption(prompt string) bool {
	name, _, _ := strings.Cut(prompt, "=")
	return slices.Contains([]string{
		"-h", "--help", "-V", "--version", "-n", "--headless", "--yolo", "--agent", "--model",
		"--settings-profile", "--agent-session", "--automation", "--overlay", "--yolo",
	}, name)
}
