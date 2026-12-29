package runner

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
)

// awman gets the image of an agent by itself: that of its default agent when it
// sets a session up, and any other when a command starts. A missing image and a
// login that the registry refuses don't go away by asking again, and awman has
// tried again already if the network was the reason.

// imageText is what a thread's log says of an agent's image that awman could not
// get. Its name holds a part of the repository's address, which is a ref, so
// there is only the rule that it follows. %s is what awman calls the problem.
const imageText = "awman could not get the agent's image (%s): with awman's builtin runtime it must be in the registry that runtime.builtin.imageSource names, as awman-<repository folder>-<agent name>, and awman must be allowed to read it; the runner's log has awman's own message"

// notReadyText is the same for anything else that awman lacks for the agent.
const notReadyText = "awman made the clone and could not get ready to run the agent (%s); the runner's log says why"

// imageStarts is how awman's message begins if the setup of a session failed
// because of an image. awman 0.15.3 has no code for that, only the stage, which
// also stands for a machine without its microVMs, or for a bad setting.
var imageStarts = []string{
	"Agent image", "Image source", "Build image", "Import image", // the failed line of its summary
	"a required image stage", "image ", "no image source", "registry ",
}

// notReady is the text for a session whose setup failed when awman had the clone,
// or empty if it failed before that.
func (f *setupFailed) notReady() string {
	if f.stage != daemon.StageReady && f.stage != daemon.StageReadyTimeout {
		return ""
	}
	what := "stage " + f.stage + " of the session's setup"
	if c := code(f.code); c != noCode {
		what = c
	}
	for _, start := range imageStarts {
		if strings.HasPrefix(f.why, start) {
			return fmt.Sprintf(imageText, what)
		}
	}
	return fmt.Sprintf(notReadyText, what)
}

// imageName is how awman names a repository's image of an agent, for the runner's log.
// awman makes the name from the folder that it clones into, which has the name of the
// repository.
func imageName(repo, agent string) string {
	leaf := strings.TrimRight(repo, "/")
	leaf = strings.TrimSuffix(leaf[strings.LastIndexAny(leaf, "/:")+1:], ".git")
	folder := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || strings.ContainsRune("._-", r) {
			return r
		}
		return '-'
	}, strings.ToLower(leaf))
	return "awman-" + folder + "-" + agent
}

// imageFailed reports whether a command failed because awman could not get the
// agent's image. Nothing was started then.
func imageFailed(end daemon.Command) bool {
	if end.Status != daemon.Failed || end.Result == nil {
		return false
	}
	c := end.Result.FailureCode
	// Some of these failures have no code of their own. In this stage a prompt has
	// no others.
	return strings.HasPrefix(c, "image_") || end.Result.FailureStage == daemon.StageSetup && c == "internal"
}

// The old daemon reports a concurrent first image import as a failed setup,
// without a structured code. Only that exact pre-command lock refusal is
// temporary; missing images, registry denial and exhausted setup deadlines are
// still final. No command is retried by this classification.
var errImageBusy = errors.New("awman is preparing the agent's image")

func (f *setupFailed) Is(target error) bool {
	if target != errImageBusy || f.stage != daemon.StageReady || f.code != "" {
		return false
	}
	const prefix = "Agent image: the builtin runtime is unavailable: builtin runtime is busy: another awman process held image-"
	rest, ok := strings.CutPrefix(f.why, prefix)
	if !ok {
		return false
	}
	hash, rest, ok := strings.Cut(rest, ".lock for ")
	if !ok || len(hash) != 64 || strings.Trim(hash, "0123456789abcdef") != "" {
		return false
	}
	waited, ok := strings.CutSuffix(rest, "; retry shortly")
	if !ok {
		return false
	}
	duration, err := time.ParseDuration(waited)
	return err == nil && duration >= 0
}
