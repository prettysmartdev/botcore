package command

import (
	"cmp"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/devdir"
)

// ResolveDev finds the botcore of "botcore dev send": the one of v.URL or BOTCORE_URL,
// with the token in BOTCORE_TOKEN, or else the one that "botcore dev" has or had in dir.
// Empty means config.DevDir. Whether it still runs shows when it is called.
func ResolveDev(v Viewed, dir string, getenv func(string) string) (Viewed, error) {
	if cmp.Or(v.URL, getenv("BOTCORE_URL")) != "" {
		return ResolveViewed(v, getenv)
	}
	dir = cmp.Or(dir, config.DevDir)
	last, err := devdir.Last(dir)
	if err != nil {
		return v, err
	}
	if last.URL == "" {
		return v, &Error{Code: CodeNotFound, Message: "there is no botcore dev in " + dir,
			Fix: "start \"botcore dev\" in this directory, or name its directory with --dir or another botcore with --url"}
	}
	return Viewed{URL: last.URL, Token: config.DevToken}, nil
}
