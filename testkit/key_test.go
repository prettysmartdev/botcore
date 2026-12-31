//go:build unix

package testkit

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// instance starts a real botcore on a database, as the suites do: without naming an
// installation key.
func instance(t *testing.T, botcore, url string, more ...string) (*Botcore, error) {
	t.Helper()
	return Serve(t, Reserve(t), filepath.Join(t.TempDir(), "log"), func(listen string) *exec.Cmd {
		cmd := exec.Command(botcore, "serve", "--listen", listen, "--bus-listen", "127.0.0.1:0")
		cmd.Env = append(append(os.Environ(), databaseEnv+"="+url, "BOTCORE_TOKEN="+Token("testkit")), more...)
		return cmd
	})
}

// Whoever starts a botcore with this package needs to know nothing about keys. An
// instance with another key than the database's doesn't start, so those that do have
// the same one.
func TestServeGivesAKey(t *testing.T) {
	botcore := filepath.Join(t.TempDir(), "botcore")
	if err := Build(Program{Out: botcore, Dir: "../server", Pkg: "./cmd/botcore"}); err != nil {
		t.Fatal(err)
	}
	url, other := Database(t, "testkit"), Database(t, "testkit")
	for _, db := range []string{url, other} {
		Migrate(t, botcore, append(os.Environ(), databaseEnv+"="+db))
	}

	first, err := instance(t, botcore, url)
	if err != nil {
		t.Fatal(err)
	}
	first.Crash()
	first.Start()
	if strings.HasPrefix(url, "sqlite:") { // which one instance has at a time
		first.Stop()
	}
	second, err := instance(t, botcore, url)
	if err != nil {
		t.Fatalf("a second instance on the database: %v", err)
	}
	for _, b := range []*Botcore{first, second} {
		if b == first && strings.HasPrefix(url, "sqlite:") {
			continue
		}
		if err := reachable(b); err != nil {
			t.Error(err)
		}
	}
	if Key(t, botcore, url) == Key(t, botcore, other) {
		t.Error("two databases have the same key")
	}

	// A key that a test names is the one that counts.
	second.Stop()
	if _, err := instance(t, botcore, url, keyEnv+"="+Key(t, botcore, other)); err == nil {
		t.Error("an instance started with the key of another database")
	}
	if _, err := instance(t, botcore, other, keyEnv+"="+Key(t, botcore, other)); err != nil {
		t.Error(err)
	}
}
