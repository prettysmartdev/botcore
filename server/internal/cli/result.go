package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

// Exit codes besides 0, 1 and 2, for commands that a program runs, such as a Job in
// Kubernetes. The help of these commands and aspec/uxui/cli.md have them.
const (
	exitNeedsAction = 3 // a migration is needed; the id has another token
	exitTooLate     = 4 // the database is newer; the token was revoked
	exitUnreachable = 5 // it may work later
	exitOldLayout   = 6
)

// problem is why a command failed, in its result.
type problem struct {
	Message string `json:"message,omitempty"`
	Fix     string `json:"fix,omitempty"`
}

// textLimit is how long a text in a result can be. The termination message of a
// container has 4096 bytes, and one byte of a text can take six in JSON.
const textLimit = 1024

func problemOf(err error) problem {
	if err == nil {
		return problem{}
	}
	p := problem{Message: short(err.Error())}
	var ce *command.Error
	if errors.As(err, &ce) {
		p.Fix = short(ce.Fix)
	}
	return p
}

// short cuts a text, and leaves nothing in it that takes more room in JSON.
func short(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < ' ' || r == '\u2028' || r == '\u2029' {
			return ' '
		}
		return r
	}, s)
	if len(s) > textLimit {
		s = strings.ToValidUTF8(s[:textLimit], "")
	}
	return s
}

// writeResult writes a result as one line of JSON to a file. It writes in place,
// because the file may be a mount in a file system that is read-only.
func writeResult(path string, v any) error {
	if path == "" {
		return nil
	}
	b, err := encodeLine(v)
	if err == nil {
		err = os.WriteFile(path, b, 0o644)
	}
	if err != nil {
		return fmt.Errorf("the result can't be written to --output: %w", err)
	}
	return nil
}

// checkWait checks what --wait says.
func checkWait(wait time.Duration) error {
	if wait < 0 {
		return errors.New("--wait is below 0")
	}
	return nil
}

// awaitDatabase waits for the database for as long as --wait says.
func awaitDatabase(ctx context.Context, e Env, name string, cfg config.Config, wait time.Duration) error {
	return command.AwaitDatabase(ctx, cfg, wait, func(err error) {
		fmt.Fprintf(e.Stderr, "botcore %s: trying again for up to %v: %s\n", name, wait, short(err.Error()))
	})
}

func encodeLine(v any) ([]byte, error) {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	err := enc.Encode(v)
	return []byte(b.String()), err
}

// unreachable reports whether a failure is the database's, so that the same command may
// work later.
func unreachable(err error) bool {
	var ce *command.Error
	return errors.Is(err, command.ErrUnreachable) || errors.As(err, &ce) && ce.Code == command.CodeUnavailable
}
