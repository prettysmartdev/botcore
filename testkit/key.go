//go:build unix

package testkit

import (
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
)

// The settings of botcore that Serve reads or gives.
const (
	databaseEnv = "BOTCORE_DATABASE_URL"
	keyEnv      = "BOTCORE_INSTALLATION_KEY"
	keyFileEnv  = "BOTCORE_INSTALLATION_KEY_FILE"
)

// keys are the installation keys that Key has made, by the URLs of their databases.
var keys struct {
	sync.Mutex
	of map[string]string
}

// Key is the installation key for the database at url. The first call has a botcore
// make it, and later ones return the same, because all instances on a database need
// one key.
func Key(t testing.TB, botcore, url string) string {
	t.Helper()
	key, err := keyFor(botcore, url)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func keyFor(botcore, url string) (string, error) {
	keys.Lock()
	defer keys.Unlock()
	if key := keys.of[url]; key != "" {
		return key, nil
	}
	var stderr strings.Builder
	cmd := exec.Command(botcore, "key", "create")
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("key create: %w\n%s", err, stderr.String())
	}
	if keys.of == nil {
		keys.of = map[string]string{}
	}
	keys.of[url] = strings.TrimSpace(string(out))
	return keys.of[url], nil
}

// withKey gives a botcore that is about to start the key of its database, unless its
// environment has a key or names no database.
func withKey(cmd *exec.Cmd) error {
	env := cmd.Environ()
	url := setting(env, databaseEnv)
	if url == "" || setting(env, keyEnv) != "" || setting(env, keyFileEnv) != "" {
		return nil
	}
	key, err := keyFor(cmd.Path, url)
	if err != nil {
		return err
	}
	cmd.Env = append(env, keyEnv+"="+key)
	return nil
}

// setting is the value that a process with this environment sees: the last one.
func setting(env []string, name string) string {
	for _, v := range slices.Backward(env) {
		if v, ok := strings.CutPrefix(v, name+"="); ok {
			return v
		}
	}
	return ""
}
