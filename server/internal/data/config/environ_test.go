package config_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestUnknownVariables(t *testing.T) {
	for name, near := range map[string]string{
		"BOTCORE_LEASE_TLL": "BOTCORE_LEASE_TTL", "BOTCORE_LEASETTL": "BOTCORE_LEASE_TTL", "BOTCORE_WORKER": "BOTCORE_WORKERS",
		"BOTCORE_DATABASE": "BOTCORE_DATABASE_URL", "BOTCORE_TOKENS": "BOTCORE_TOKEN", "BOTCORE_BUZZ": "BOTCORE_BUS",
		"BOTCORE_MAX_TENANT_TURN": "BOTCORE_MAX_TENANT_TURNS", "BOTCORE_SOMETHING_ELSE_ENTIRELY": "", "BOTCORE_": "",
		"BOTCORE_PORT": "", "BOTCORE_lease_ttl": "",
	} {
		err := config.CheckEnviron([]string{"PATH=/bin", name + "=hunter2"})
		if !errors.Is(err, model.ErrConfig) || !strings.Contains(err.Error(), name+" ") {
			t.Errorf("%s: %v; want a model.ErrConfig that names it", name, err)
			continue
		}
		if _, got, _ := strings.Cut(err.Error(), "did you mean "); strings.TrimSuffix(got, "?") != near {
			t.Errorf("%s: %q; want %q suggested", name, err, near)
		}
		if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("the error shows the value: %v", err)
		}
	}
	// All of them at once, so that nobody has to start it once for each.
	err := config.CheckEnviron([]string{"BOTCORE_B=1", "BOTCORE_WORKERS=", "BOTCORE_A=1"})
	if err == nil || strings.Count(err.Error(), "\n") != 2 {
		t.Errorf("three wrong variables: %v", err)
	}
}

func TestVariablesThatAreFine(t *testing.T) {
	environ := []string{"PATH=/bin", "HOME=", "=C:=C:\\", "BOTCORE=x", "MY_BOTCORE_THING=1",
		"BOTCORE_URL=http://botcore:8080", "BOTCORE_TEST_DATABASE_URL=postgres://db", "BOTCORE_TEST_ANYTHING=",
		// From Kubernetes, for services called botcore and botcore-db.
		"BOTCORE_SERVICE_HOST=10.0.0.1", "BOTCORE_SERVICE_PORT=8080", "BOTCORE_SERVICE_PORT_HTTP=8080",
		"BOTCORE_PORT=tcp://10.0.0.1:8080", "BOTCORE_PORT_8080_TCP=tcp://10.0.0.1:8080", "BOTCORE_PORT_8080_TCP_PROTO=tcp",
		"BOTCORE_PORT_8080_TCP_PORT=8080", "BOTCORE_PORT_8080_TCP_ADDR=10.0.0.1",
		"BOTCORE_DB_SERVICE_HOST=10.0.0.2", "BOTCORE_DB_PORT=tcp://10.0.0.2:5432", "BOTCORE_DB_PORT_5432_TCP_ADDR=10.0.0.2"}
	for _, s := range config.Settings() {
		environ = append(environ, s.Env+"=x") // Resolve says if a value is wrong
	}
	if err := config.CheckEnviron(environ); err != nil {
		t.Error(err)
	}
}

func TestEmptyVariables(t *testing.T) {
	for _, s := range config.Settings() {
		err := config.CheckEnviron([]string{s.Env + "="})
		if s.Env == "BOTCORE_TOKEN" { // no such token
			if err != nil {
				t.Error(err)
			}
		} else if !errors.Is(err, model.ErrConfig) || !strings.Contains(err.Error(), s.Env+" is empty") {
			t.Errorf("%s=: %v; want it refused", s.Env, err)
		}
	}
}
