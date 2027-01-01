package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/prettysmartdev/botcore/server/internal/command"
)

// ExitQuestionOpen is the exit code of "botcore dev send" if the agent asks something
// and nobody has answered: there is no terminal to ask in, or its input ended.
const ExitQuestionOpen = 8

// ErrQuestionOpen is what Env.Send returns then. It has told the person about it.
var ErrQuestionOpen = errors.New("a question is open")

// Send is a message for a thread, and where the reply goes.
type Send struct {
	// URL and Token are for a client.
	URL, Token string
	// Thread is empty for a new one. Then Runtime is the one to start it on, or empty
	// for the only one that there is.
	Thread, Runtime string
	// Message is empty to follow the turn that runs in Thread.
	Message string
	// Again has the flags with which the same command finds this botcore again.
	Again string
	// Input is a terminal to ask in. Nil if there is none: then nothing is answered.
	Input io.Reader
	// Plain says that the terminal only takes text.
	Plain          bool
	Stdout, Stderr io.Writer
}

// devSend runs "botcore dev send".
func devSend(ctx context.Context, e Env, args []string) int {
	const name = "dev send"
	s := Send{Stdout: e.Stdout, Stderr: e.Stderr, Plain: !e.canView()}
	var at command.Viewed
	var dir string
	pos, err := parseArgs(name, args, map[string]any{"thread": &s.Thread, "runtime": &s.Runtime, "dir": &dir, "url": &at.URL})
	if err == nil {
		s.Message, err = message(pos, s)
	}
	if err != nil {
		return misused(e, name, err)
	}
	s.Again = again(dir, at.URL)
	at, err = command.ResolveDev(at, dir, e.Getenv)
	if err != nil {
		return failed(e, name, err)
	}
	s.URL, s.Token = at.URL, at.Token
	if e.Terminal && e.InputTerminal && e.ErrorTerminal {
		s.Input = e.Stdin
	}
	if e.Send == nil {
		return failed(e, name, errors.New("this botcore can't send"))
	}
	switch err := e.Send(ctx, s); {
	case errors.Is(err, ErrQuestionOpen):
		return ExitQuestionOpen
	case err != nil:
		return failed(e, name, err)
	}
	return 0
}

// message is the one in the arguments. An empty one is a mistake, as of a variable that
// isn't set, and not the wish to follow the turn that runs.
func message(pos []string, s Send) (string, error) {
	switch {
	case s.Thread != "" && s.Runtime != "":
		return "", errors.New("--runtime is for a new thread, and the one in --thread has its runtime; leave one of them out")
	case len(pos) > 1:
		return "", fmt.Errorf("unexpected argument %q; put the message in quotes", pos[1])
	case len(pos) == 1 && strings.TrimSpace(pos[0]) == "":
		return "", errors.New("the message is empty")
	case len(pos) == 1:
		return pos[0], nil
	case s.Thread == "":
		return "", errors.New("a message is missing, such as botcore dev send \"hello\"; only with --thread it can be left out, to follow the turn that runs")
	}
	return "", nil
}

// again are the flags that name the botcore, for a command to copy.
func again(dir, at string) string {
	out := ""
	if dir != "" {
		out += " --dir " + quoted(dir)
	}
	if at != "" {
		if u, err := url.Parse(at); err == nil {
			at = u.Redacted()
		}
		out += " --url " + quoted(at)
	}
	return out
}

// quoted is an argument for a shell.
func quoted(arg string) string {
	plain := func(r rune) bool {
		return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-_./:@%+=,", r)
	}
	if strings.IndexFunc(arg, func(r rune) bool { return !plain(r) }) < 0 {
		return arg
	}
	return "'" + strings.ReplaceAll(clean(arg), "'", `'\''`) + "'"
}
