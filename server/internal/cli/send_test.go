package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

func TestDevSend(t *testing.T) {
	const at = "http://127.0.0.1:8080"
	here := map[string]string{"BOTCORE_URL": at, "BOTCORE_TOKEN": "b"}
	dir := filepath.Join(t.TempDir(), "my dev")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "dev.lock"), []byte(`{"pid":1,"url":"http://127.0.0.1:8099","port":8099}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		args []string
		env  map[string]string
		ends error
		exit int
		says string
		want cli.Send
	}{
		"a message":        {args: []string{"hi"}, env: here, want: cli.Send{URL: at, Token: "b", Message: "hi"}},
		"flags behind it":  {args: []string{"hi", "--thread", "th_1"}, env: here, want: cli.Send{URL: at, Token: "b", Message: "hi", Thread: "th_1"}},
		"only a thread":    {args: []string{"--thread=th_1"}, env: here, want: cli.Send{URL: at, Token: "b", Thread: "th_1"}},
		"a dash":           {args: []string{"--runtime=r", "--", "-5"}, env: here, want: cli.Send{URL: at, Token: "b", Message: "-5", Runtime: "r"}},
		"a directory":      {args: []string{"hi", "--dir", dir}, want: cli.Send{URL: "http://127.0.0.1:8099", Token: config.DevToken, Message: "hi", Again: " --dir '" + dir + "'"}},
		"a URL":            {args: []string{"hi", "--url", at}, env: map[string]string{"BOTCORE_TOKEN": "b"}, want: cli.Send{URL: at, Token: "b", Message: "hi", Again: " --url " + at}},
		"no botcore":       {args: []string{"hi", "--dir", filepath.Join(dir, "none")}, exit: 1, says: `start "botcore dev"`},
		"no token":         {args: []string{"hi", "--url", at}, exit: 2, says: "BOTCORE_TOKEN"},
		"no message":       {env: here, exit: 2, says: "a message is missing"},
		"an empty one":     {args: []string{"", "--thread=th_1"}, env: here, exit: 2, says: "the message is empty"},
		"two":              {args: []string{"hi", "there"}, env: here, exit: 2, says: "in quotes"},
		"too much":         {args: []string{"hi", "--thread=th_1", "--runtime=r"}, env: here, exit: 2, says: "--runtime is for a new thread"},
		"an open question": {args: []string{"hi"}, env: here, ends: fmt.Errorf("x: %w", cli.ErrQuestionOpen), exit: cli.ExitQuestionOpen, want: cli.Send{URL: at, Token: "b", Message: "hi"}},
		"a mistake":        {args: []string{"hi"}, env: here, ends: command.Invalid(&command.Error{Message: "several", Fix: "choose"}), exit: 2, says: "Fix: choose", want: cli.Send{URL: at, Token: "b", Message: "hi"}},
		"a failure":        {args: []string{"hi"}, env: here, ends: errors.New("the turn failed"), exit: 1, says: "the turn failed", want: cli.Send{URL: at, Token: "b", Message: "hi"}},
	} {
		var out, errs bytes.Buffer
		var got cli.Send
		exit := cli.Run(t.Context(), cli.Env{Args: append([]string{"dev", "send"}, tc.args...), Getenv: func(k string) string { return tc.env[k] },
			Stdout: &out, Stderr: &errs, Send: func(_ context.Context, s cli.Send) error {
				s.Stdout, s.Stderr, s.Plain = nil, nil, false
				got = s
				return tc.ends
			}})
		if exit != tc.exit || !strings.Contains(errs.String(), tc.says) || out.Len() > 0 || got != tc.want {
			t.Errorf("%s: exit %d, %q, sent %+v", name, exit, errs.String(), got)
		}
	}
}

// It asks only if all three are a terminal.
func TestDevSendAsks(t *testing.T) {
	for i := range 8 {
		in, out, errs := i&1 > 0, i&2 > 0, i&4 > 0
		asks := false
		cli.Run(t.Context(), cli.Env{Args: []string{"dev", "send", "hi"}, Getenv: func(k string) string { return map[string]string{"BOTCORE_URL": "http://here", "BOTCORE_TOKEN": "b"}[k] },
			Stdin: strings.NewReader(""), InputTerminal: in, Terminal: in && out, ErrorTerminal: errs, Stdout: &bytes.Buffer{}, Stderr: &bytes.Buffer{},
			Send: func(_ context.Context, s cli.Send) error { asks = s.Input != nil; return nil }})
		if asks != (in && out && errs) {
			t.Errorf("stdin %v, stdout %v, stderr %v: it asks: %v", in, out, errs, asks)
		}
	}
}

func TestHelpHasDevSend(t *testing.T) {
	if _, out, _ := run(t, "help"); !strings.Contains(out, "\n  dev send ") {
		t.Errorf("the list has no dev send:\n%s", out)
	}
}
