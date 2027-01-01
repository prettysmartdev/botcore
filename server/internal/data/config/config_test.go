package config_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func env(kv ...string) func(string) string {
	m := map[string]string{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return func(k string) string { return m[k] }
}

func defaults() config.Config {
	return config.Config{Listen: "127.0.0.1:8080", LeaseTTL: 30 * time.Second, SweepInterval: time.Second,
		Workers: 8, MaxAttempts: 5, MaxQueued: 100, MaxTenantTurns: 10000, Tree: model.DefaultTreeLimits,
		AskHoldLimit: 15 * time.Minute, DeletionRedelivery: time.Minute, OutboxRedelivery: time.Minute, PollInterval: time.Second, NoRunnerAfter: 10 * time.Second,
		BusListen:     ":6222",
		Limits:        config.Limits{}.OrDefault(),
		DBIdleTimeout: 10 * time.Second, DBLockTimeout: 10 * time.Second, StopTimeout: 15 * time.Second, TraceBackground: 0.01}
}

func TestDefaults(t *testing.T) {
	got, rest, err := config.Resolve(nil, env())
	if err != nil {
		t.Fatal(err)
	}
	if want := defaults(); got != want || len(rest) != 0 {
		t.Fatalf("got %+v and %v; want %+v", got, rest, want)
	}
}

func TestEverySettingFromTheEnvironment(t *testing.T) {
	key := instkey.New()
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte(key.Reveal()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, _, err := config.Resolve(nil, env(
		"BOTCORE_DATABASE_URL", "postgres://db", "BOTCORE_WAIT", "17s", "BOTCORE_LISTEN", ":1", "BOTCORE_TOKEN", "s3cret of 16 byte",
		"BOTCORE_INSTALLATION_KEY_FILE", keyFile,
		"BOTCORE_LEASE_TTL", "2m", "BOTCORE_SWEEP_INTERVAL", "50ms", "BOTCORE_WORKERS", "2",
		"BOTCORE_MAX_ATTEMPTS", "3", "BOTCORE_MAX_QUEUED", "4", "BOTCORE_MAX_TENANT_TURNS", "11", "BOTCORE_TREE_DEPTH", "5",
		"BOTCORE_TREE_CHILDREN", "6", "BOTCORE_TREE_THREADS", "7",
		"BOTCORE_ASK_HOLD_LIMIT", "8m", "BOTCORE_DELETION_REDELIVERY", "9s", "BOTCORE_OUTBOX_REDELIVERY", "10s",
		"BOTCORE_BUS", "poll", "BOTCORE_BUS_LISTEN", "10.0.0.1:7", "BOTCORE_BUS_ADVERTISE", "bus.example:8", "BOTCORE_BUS_ENCRYPT", "true", "BOTCORE_POLL_INTERVAL", "11s", "BOTCORE_NO_RUNNER_AFTER", "14s",
		"BOTCORE_TLS_CERT", "c.pem", "BOTCORE_TLS_KEY", "k.pem",
		"BOTCORE_MAX_REQUEST_BYTES", "12", "BOTCORE_MAX_INPUT_BYTES", "13", "BOTCORE_MAX_RESULT_BYTES", "14", "BOTCORE_MAX_EVENT_BYTES", "15",
		"BOTCORE_MAX_OUTBOX_BYTES", "16", "BOTCORE_MAX_TEXT_BYTES", "17", "BOTCORE_MAX_STREAMS", "18",
		"BOTCORE_DB_POOL_SIZE", "21", "BOTCORE_CATCH_UPS", "19", "BOTCORE_TENANT_CATCH_UPS", "20",
		"BOTCORE_DB_IDLE_TIMEOUT", "12s", "BOTCORE_DB_LOCK_TIMEOUT", "13s",
		"BOTCORE_DRAIN_DELAY", "15s", "BOTCORE_STOP_TIMEOUT", "16s",
		"BOTCORE_OPS_LISTEN", ":2", "BOTCORE_METRICS_TENANT_LABELS", "false", "BOTCORE_TRACE_BACKGROUND_RATIO", "0.5"))
	if err != nil {
		t.Fatal(err)
	}
	want := config.Config{DatabaseURL: "postgres://db", Wait: 17 * time.Second, Listen: ":1", Token: "s3cret of 16 byte", LeaseTTL: 2 * time.Minute,
		InstallationKey: key, InstallationKeyFile: keyFile,
		SweepInterval: 50 * time.Millisecond, Workers: 2, MaxAttempts: 3, MaxQueued: 4, MaxTenantTurns: 11,
		Tree: model.TreeLimits{Depth: 5, Children: 6, Threads: 7}, AskHoldLimit: 8 * time.Minute,
		DeletionRedelivery: 9 * time.Second, OutboxRedelivery: 10 * time.Second, Bus: "poll", PollInterval: 11 * time.Second, NoRunnerAfter: 14 * time.Second,
		BusListen: "10.0.0.1:7", BusAdvertise: "bus.example:8", BusEncrypt: true,
		TLSCert: "c.pem", TLSKey: "k.pem", DBPoolSize: 21, CatchUps: 19, TenantCatchUps: 20,
		Limits:        config.Limits{Request: 12, Input: 13, Result: 14, Event: 15, Outbox: 16, Text: 17, Streams: 18}.OrDefault(),
		DBIdleTimeout: 12 * time.Second, DBLockTimeout: 13 * time.Second,
		DrainDelay: 15 * time.Second, StopTimeout: 16 * time.Second,
		OpsListen: ":2", NoTenantLabels: true, TraceBackground: 0.5}
	if got != want {
		t.Fatalf("got %+v; want %+v", got, want)
	}
	// A new field needs a line above.
	for i, v := 0, reflect.ValueOf(want); i < v.NumField(); i++ {
		if v.Field(i).IsZero() {
			t.Errorf("this test doesn't set %s", v.Type().Field(i).Name)
		}
	}
}

func TestFlagWins(t *testing.T) {
	got, rest, err := config.Resolve([]string{"--workers=3", "-listen", ":2", "left", "--workers=9"},
		env("BOTCORE_WORKERS", "nonsense", "BOTCORE_LISTEN", ":1", "BOTCORE_MAX_QUEUED", "5"))
	if err != nil {
		t.Fatal(err) // the variable the flag overrides is not even read
	}
	if got.Workers != 3 || got.Listen != ":2" || got.MaxQueued != 5 {
		t.Fatalf("got %+v; want workers 3, listen :2 and max-queued 5", got)
	}
	// Flags end at the first argument that is not one.
	if !reflect.DeepEqual(rest, []string{"left", "--workers=9"}) {
		t.Fatalf("left over: %v", rest)
	}
}

func TestSecretsAreNotFlags(t *testing.T) {
	for _, s := range config.Settings() {
		if want := s.Name == "token" || s.Name == "database-url" || s.Name == "installation-key"; s.Secret != want {
			t.Errorf("setting %s has Secret=%v", s.Name, s.Secret)
		}
		if !s.Secret {
			continue
		}
		_, _, err := config.Resolve([]string{"--" + s.Name + "=hunter2"}, env())
		if err == nil {
			t.Errorf("--%s was accepted as a flag", s.Name)
		} else if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("the error shows the secret: %v", err)
		}
	}
}

func TestBadValuesNameTheirSource(t *testing.T) {
	for _, tc := range []struct {
		args []string
		env  func(string) string
		want []string
	}{
		{nil, env("BOTCORE_WORKERS", "many"), []string{"BOTCORE_WORKERS", `"many"`}},
		{nil, env("BOTCORE_MAX_QUEUED", "0"), []string{"BOTCORE_MAX_QUEUED", "at least 1"}},
		{nil, env("BOTCORE_LEASE_TTL", "30"), []string{"BOTCORE_LEASE_TTL", `"30"`}},
		{nil, env("BOTCORE_SWEEP_INTERVAL", "1ms"), []string{"BOTCORE_SWEEP_INTERVAL", "at least 10ms"}},
		{[]string{"--lease-ttl=1ms"}, env("BOTCORE_LEASE_TTL", "1m"), []string{"--lease-ttl", "at least 1s"}},
		{[]string{"--tree-depth=-1"}, env(), []string{"--tree-depth", "at least 1"}},
		{[]string{"--nope"}, env(), []string{"nope"}},
		{nil, env("BOTCORE_DRAIN_DELAY", "-1s"), []string{"BOTCORE_DRAIN_DELAY", "at least 0s"}},
		{nil, env("BOTCORE_STOP_TIMEOUT", "0s"), []string{"BOTCORE_STOP_TIMEOUT", "at least 1s"}},
		{nil, env("BOTCORE_TLS_CERT", "c.pem"), []string{"BOTCORE_TLS_CERT", "BOTCORE_TLS_KEY"}},
		{nil, env("BOTCORE_METRICS_TENANT_LABELS", "no"), []string{"BOTCORE_METRICS_TENANT_LABELS", "true or false"}},
		{nil, env("BOTCORE_TRACE_BACKGROUND_RATIO", "1.1"), []string{"BOTCORE_TRACE_BACKGROUND_RATIO", "from 0 to 1"}},
		{nil, env("BOTCORE_TRACE_BACKGROUND_RATIO", "NaN"), []string{"BOTCORE_TRACE_BACKGROUND_RATIO", "from 0 to 1"}},
		{nil, env("BOTCORE_LISTEN", ":1", "BOTCORE_OPS_LISTEN", ":1"), []string{"BOTCORE_OPS_LISTEN", "BOTCORE_LISTEN"}},
		{[]string{"--tls-key=k.pem"}, env(), []string{"BOTCORE_TLS_CERT", "BOTCORE_TLS_KEY"}},
	} {
		_, _, err := config.Resolve(tc.args, tc.env)
		if err == nil {
			t.Errorf("%v: no error; want one with %q", tc.args, tc.want)
			continue
		}
		for _, w := range tc.want {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%v: %q doesn't say %q", tc.args, err, w)
			}
		}
	}
}

// An empty flag, as from --listen="$UNSET", must not turn a setting into
// its zero value.
func TestEmptyFlag(t *testing.T) {
	for _, s := range config.Settings() {
		if s.Secret {
			continue
		}
		got, _, err := config.Resolve([]string{"--" + s.Name + "="}, env())
		if err == nil && got != defaults() {
			t.Errorf("--%s= was accepted and gave %+v; want an error or the default", s.Name, got)
		}
	}
}

func TestShortToken(t *testing.T) {
	const short = "fifteen bytes.."
	_, _, err := config.Resolve(nil, env("BOTCORE_TOKEN", short))
	if !errors.Is(err, model.ErrConfig) || !strings.Contains(err.Error(), "BOTCORE_TOKEN") || !strings.Contains(err.Error(), "16 bytes") || strings.Contains(err.Error(), short) {
		t.Errorf("a token of %d bytes: %v; want an error that names the variable and the limit, and not the token", len(short), err)
	}
	if got, _, err := config.Resolve(nil, env("BOTCORE_TOKEN", short+".")); err != nil || got.Token != short+"." {
		t.Errorf("a token of 16 bytes: %+v, %v", got, err)
	}
}

// The installation key comes from a file or from the variable, in the one form that
// botcore makes, and no message has a part of it.
func TestInstallationKey(t *testing.T) {
	key := instkey.New()
	dir := t.TempDir()
	file := func(name, text string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	good := file("good", key.Reveal()+"\n")
	for _, e := range []func(string) string{env("BOTCORE_INSTALLATION_KEY", key.Reveal()), env("BOTCORE_INSTALLATION_KEY_FILE", good)} {
		c, _, err := config.Resolve(nil, e)
		if err != nil || c.InstallationKey != key || c.NeedKey("this") != nil {
			t.Fatalf("the key doesn't arrive: %v", err)
		}
	}
	c, _, err := config.Resolve(nil, env())
	if err != nil || !c.InstallationKey.IsZero() {
		t.Fatalf("without the settings: %v", err)
	}
	if err := c.NeedKey("botcore serve"); !errors.Is(err, model.ErrConfig) || !strings.Contains(err.Error(), "botcore init") || !strings.Contains(err.Error(), "BOTCORE_INSTALLATION_KEY_FILE") {
		t.Errorf("an instance without a key hears: %v", err)
	}
	text := key.Reveal()
	wrong := []byte(text)
	wrong[12] ^= 1
	for _, tc := range []struct {
		name string
		env  func(string) string
		want string
	}{
		{"both", env("BOTCORE_INSTALLATION_KEY", text, "BOTCORE_INSTALLATION_KEY_FILE", good), "set one of the two"},
		{"cut off", env("BOTCORE_INSTALLATION_KEY", text[:30]), "not whole"},
		{"one wrong character", env("BOTCORE_INSTALLATION_KEY", string(wrong)), "wrong character"},
		{"another version", env("BOTCORE_INSTALLATION_KEY", "bck_7_"+text[6:]), "version"},
		{"a password", env("BOTCORE_INSTALLATION_KEY", "correct horse battery staple"), "not an installation key"},
		{"an empty file", env("BOTCORE_INSTALLATION_KEY_FILE", file("empty", "")), "is empty"},
		{"a file that is cut off", env("BOTCORE_INSTALLATION_KEY_FILE", file("cut", text[:41])), "not whole"},
		{"no such file", env("BOTCORE_INSTALLATION_KEY_FILE", filepath.Join(dir, "none")), "read the file"},
	} {
		_, _, err := config.Resolve(nil, tc.env)
		if !errors.Is(err, model.ErrConfig) || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "BOTCORE_INSTALLATION_KEY") {
			t.Errorf("%s: %v; want an error with %q that names the setting", tc.name, err, tc.want)
		}
		if err != nil && (strings.Contains(err.Error(), text[6:20]) || strings.Contains(err.Error(), "horse")) {
			t.Errorf("%s: the error shows the key: %v", tc.name, err)
		}
	}
	if _, _, err := config.Resolve([]string{"--installation-key=" + text}, env()); err == nil {
		t.Error("the key was accepted as a flag")
	}
	if shown := fmt.Sprintf("%v %+v %#v", c, c, key); strings.Contains(shown, text[6:20]) {
		t.Errorf("a printed configuration shows the key: %s", shown)
	}
}
