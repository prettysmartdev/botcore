package config

import (
	"slices"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

// DevToken is the admin token of "botcore dev". It is the same everywhere, so it
// is no secret, and no other botcore takes it: see the setting "token".
const DevToken = "botcore-dev-token-not-a-secret"

// DevDir is where "botcore dev" keeps its files unless it is told otherwise.
const DevDir = ".botcore"

// devDefaults are the settings for which "botcore dev" has defaults of its own. The
// lease isn't one of them, although a shorter one would bring the turns of a killed
// runner back sooner: a runner that is paused in a debugger must keep its turn.
var devDefaults = map[string]string{
	"BOTCORE_SWEEP_INTERVAL":  "250ms",
	"BOTCORE_NO_RUNNER_AFTER": "3s",
	// Dev mode stays on this machine, and two of it don't want the same port.
	"BOTCORE_BUS_LISTEN": "127.0.0.1:0",
}

// devFixed are the settings that "botcore dev" decides itself. It must not touch
// the database that the environment names for something else.
var devFixed = []string{DatabaseEnv, "BOTCORE_LISTEN", "BOTCORE_TLS_CERT", "BOTCORE_TLS_KEY", "BOTCORE_TOKEN", "BOTCORE_OPS_LISTEN",
	instkey.Env, instkey.EnvFile}

// ResolveDev is Resolve for "botcore dev". It takes the settings from the
// environment, except those that dev mode decides, and returns the names of these
// that are set and not used. The caller sets the database and the address.
func ResolveDev(getenv func(string) string) (Config, []string, error) {
	c, _, err := Resolve(nil, func(name string) string {
		if slices.Contains(devFixed, name) {
			return ""
		}
		if v := getenv(name); v != "" {
			return v
		}
		return devDefaults[name]
	})
	c.Token, c.Listen = DevToken, ""
	var unused []string
	for _, name := range devFixed {
		// Dev mode's own token comes from the file of variables that it writes.
		if v := getenv(name); v != "" && v != DevToken {
			unused = append(unused, name)
		}
	}
	return c, unused, err
}
