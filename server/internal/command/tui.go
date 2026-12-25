package command

import (
	"cmp"
	"errors"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
)

// ErrNoTerminal: a view was asked for where nobody could see it.
var ErrNoTerminal = &Error{Code: CodeInvalid, Message: "it needs a terminal for its input and its output, and one that can move the cursor",
	Fix: "run it in a terminal, not in a pipe or a script and not with TERM=dumb; \"botcore dev --no-tui\" prints a log"}

// Viewed is the botcore that a view shows.
type Viewed struct{ URL, Token string }

// ResolveViewed fills in what wasn't given from the environment. An error is one of
// the settings.
func ResolveViewed(v Viewed, getenv func(string) string) (Viewed, error) {
	v.URL, v.Token = cmp.Or(v.URL, getenv("BOTCORE_URL")), cmp.Or(v.Token, getenv("BOTCORE_TOKEN"))
	if v.URL == "" {
		return v, config.Invalid(errors.New("say which botcore to show, with --url or BOTCORE_URL; botcore dev prints its own, and writes it to dev.env"))
	}
	if _, err := address(v.URL); err != nil {
		return v, err
	}
	if v.Token == "" {
		return v, config.Invalid(errors.New("there is no token to connect with; set BOTCORE_TOKEN to one that \"botcore token create\" printed, or to that of botcore dev, which is in dev.env"))
	}
	return v, nil
}
