//go:build unix

// Package clones gives the sessions of the stand-in for awman real directories,
// and runs fakeagent in them.
package clones

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
)

// Clones are the directories of one daemon's sessions.
type Clones struct {
	d                  *daemontest.Daemon
	dir, agent, ledger string
	// Started, if it is set, is called before each sandbox starts, with what
	// Read says of its directory.
	Started func(run *daemontest.Run, files string)
	// Journal, if it is set, is where the agent finds the journal. aw has that
	// from its manifest.
	Journal string
}

// New keeps the clones of d below dir. agent is the path of fakeagent, and
// ledger the address that hears of each clone and each action.
func New(d *daemontest.Daemon, dir, agent, ledger string) *Clones {
	return &Clones{d: d, dir: filepath.Join(dir, "clones"), agent: agent, ledger: ledger}
}

func (c *Clones) path(session string) string { return filepath.Join(c.dir, session) }

// Setup tells the ledger of a new clone, and goes on when that has answered.
func (c *Clones) Setup(ctx context.Context, s daemontest.Session) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.ledger+"/clone?"+url.Values{"id": {s.ID}}.Encode(), nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	return res.Body.Close()
}

// Agent runs fakeagent in the session's directory.
func (c *Clones) Agent() daemontest.Agent {
	return daemontest.Process(func(run *daemontest.Run) (*exec.Cmd, error) {
		dir := c.path(run.Session)
		// The first sandbox of a session finds what awman fetched for it, and
		// every later one what the one before it left.
		if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
			if err := write(dir, c.d.Files(run.Session)); err != nil {
				return nil, err
			}
		}
		if c.Started != nil {
			files, err := Read(dir)
			if err != nil {
				return nil, err
			}
			c.Started(run, files)
		}
		cmd := exec.Command(c.agent)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "KILLTEST_LEDGER="+c.ledger, "KILLTEST_PROMPT="+run.Prompt,
			"KILLTEST_COMMAND="+run.Command, "KILLTEST_ATTEMPT="+strconv.Itoa(run.Attempt))
		if c.Journal != "" {
			cmd.Env = append(cmd.Env, "KILLTEST_JOURNAL="+c.Journal)
		}
		for name, value := range run.Env {
			cmd.Env = append(cmd.Env, name+"="+value)
		}
		return cmd, nil
	})
}

// Look is for daemontest's Look.
func (c *Clones) Look(session string) (string, bool) {
	files, err := Read(c.path(session))
	return files, err == nil
}

// Partial is how the name of a file begins that isn't whole yet. Read leaves it
// out.
const Partial = ".partial-"

// Read puts all files of a directory into one text, which stands for them in
// the stand-in. The same files always give the same text, and none give an
// empty one.
func Read(dir string) (string, error) {
	list, err := os.ReadDir(dir)
	if err != nil || len(list) == 0 {
		return "", err
	}
	files := map[string]string{}
	for _, f := range list {
		if strings.HasPrefix(f.Name(), Partial) {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, f.Name()))
		if err != nil {
			return "", err
		}
		files[f.Name()] = string(b)
	}
	text, err := json.Marshal(files)
	return string(text), err
}

// write makes a directory with the files of a text from Read.
func write(dir, text string) error {
	files := map[string]string{}
	if text != "" {
		if err := json.Unmarshal([]byte(text), &files); err != nil {
			return fmt.Errorf("the files of a clone: %w", err)
		}
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			return err
		}
	}
	return nil
}
