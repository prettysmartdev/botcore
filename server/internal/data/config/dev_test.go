package config

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestResolveDev(t *testing.T) {
	env := map[string]string{"BOTCORE_DATABASE_URL": "postgres://production/db", "BOTCORE_TOKEN": "a-token-of-somebody", "BOTCORE_LISTEN": ":80", "BOTCORE_LEASE_TTL": "9s"}
	c, unused, err := ResolveDev(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if c.DatabaseURL != "" || c.Listen != "" || c.Token != DevToken {
		t.Errorf("it took %q, %q and %q from the environment", c.DatabaseURL, c.Listen, c.Token)
	}
	if want := []string{"BOTCORE_DATABASE_URL", "BOTCORE_LISTEN", "BOTCORE_TOKEN"}; !slices.Equal(unused, want) {
		t.Errorf("unused are %q", unused)
	}
	if c.LeaseTTL != 9*time.Second || c.SweepInterval != 250*time.Millisecond || c.NoRunnerAfter != 3*time.Second {
		t.Errorf("lease %s, sweep %s, no runner after %s", c.LeaseTTL, c.SweepInterval, c.NoRunnerAfter)
	}
	env = map[string]string{"BOTCORE_TOKEN": DevToken}
	c, unused, err = ResolveDev(func(k string) string { return env[k] })
	if err != nil || len(unused) != 0 {
		t.Errorf("with its own token: %q, %v", unused, err)
	}
	// A runner that is paused in a debugger keeps its turn as long as with serve.
	if served, _, err := Resolve(nil, func(string) string { return "" }); err != nil || c.LeaseTTL != served.LeaseTTL {
		t.Errorf("a lease lasts %s, and with serve %s, %v", c.LeaseTTL, served.LeaseTTL, err)
	}
	if _, _, err := Resolve(nil, func(k string) string { return env[k] }); !errors.Is(err, model.ErrConfig) || !strings.Contains(err.Error(), "botcore dev") {
		t.Errorf("another botcore with the token of dev mode: %v", err)
	}
}
