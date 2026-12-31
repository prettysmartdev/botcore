// Package devdir is the directory in which "botcore dev" keeps what belongs to
// one project: the database, the lock that makes it the only one there, and the
// variables that a runner and a client need.
package devdir

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
)

const (
	databaseFile = "dev.db"
	envFile      = "dev.env"
	lockFile     = "dev.lock"
	keyFile      = "dev.key"
)

// Database is where the SQLite file in the directory is.
func Database(dir string) string { return filepath.Join(dir, databaseFile) }

// LockFile is where the lock file in the directory is.
func LockFile(dir string) string { return filepath.Join(dir, lockFile) }

// State is what the last "botcore dev" in the directory said about itself. It
// stays there when that one has ended.
type State struct {
	PID int `json:"pid"`
	// URL is empty until it serves.
	URL string `json:"url"`
	// Port is the one that it had, or the one before it if it has none yet.
	Port int `json:"port"`
}

// RunningError says that another process has the directory.
type RunningError struct{ State State }

func (e *RunningError) Error() string {
	return fmt.Sprintf("another botcore dev has the directory (process %d)", e.State.PID)
}

// ErrForeign: the directory has files, and botcore dev didn't make it.
var ErrForeign = errors.New("the directory has other files, and botcore dev didn't make it")

// ErrNoLock: the directory has a database of botcore dev, but not the lock file by
// which botcore dev knows its own.
var ErrNoLock = errors.New("it has a " + databaseFile + " and no " + lockFile + ", by which botcore dev knows its own directory")

// ErrNoFile: something that isn't a plain file has the name of one of botcore dev's
// files. What it points to belongs to somebody else.
var ErrNoFile = errors.New("it is no plain file")

// errLocked is what lock returns if another process has the lock.
var errLocked = errors.New("locked")

// Dir is the directory, held by this process.
type Dir struct {
	path  string
	lock  *os.File
	state State
}

// Take makes the directory if it isn't there and takes it for this process. If
// another process has it, the error is a *RunningError. The system frees it when
// the process ends, however that happens.
//
// It takes only a directory that is new, empty or its own, so that it never writes
// over a file of somebody else. A path that is a symbolic link stands for the
// directory that it leads to, for which the same holds.
func Take(path string) (*Dir, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(path, 0o755); err != nil {
		return nil, err
	}
	if err := own(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(path, lockFile), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := lock(f); err != nil {
		_ = f.Close()
		if !errors.Is(err, errLocked) {
			return nil, fmt.Errorf("can't lock %s: %w", f.Name(), err)
		}
		state, err := Last(path)
		if err != nil {
			return nil, err
		}
		return nil, &RunningError{state}
	}
	d := &Dir{path: path, lock: f}
	last, err := Last(path)
	if err != nil {
		last = State{} // who knows who wrote that; it is only a wish for a port
	}
	d.state = State{PID: os.Getpid(), Port: last.Port}
	if err := errors.Join(d.note(), d.ignore()); err != nil {
		return nil, errors.Join(err, d.Close())
	}
	return d, nil
}

// own checks that the files in the directory are botcore dev's, if there are any.
// The lock tells, because it is always the first one.
func own(path string) error {
	for _, name := range []string{lockFile, databaseFile, databaseFile + "-wal", databaseFile + "-shm", envFile, keyFile} {
		if i, err := os.Lstat(filepath.Join(path, name)); err == nil && !i.Mode().IsRegular() {
			return fmt.Errorf("%s: %w", filepath.Join(path, name), ErrNoFile)
		}
	}
	b, err := os.ReadFile(filepath.Join(path, lockFile))
	if err == nil && (len(b) == 0 || bytes.HasPrefix(b, []byte(`{"pid":`))) {
		return nil
	}
	if err == nil {
		return ErrForeign
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	files, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	// Another start can have made the lock since then, and the others after it.
	has := func(name string) bool {
		return slices.ContainsFunc(files, func(f os.DirEntry) bool { return f.Name() == name })
	}
	switch {
	case len(files) == 0 || has(lockFile):
		return nil
	case has(databaseFile):
		return ErrNoLock
	}
	return ErrForeign
}

// Close gives the directory back.
func (d *Dir) Close() error { return d.lock.Close() }

// Database is where the SQLite file is.
func (d *Dir) Database() string { return Database(d.path) }

// EnvFile is where the variables are.
func (d *Dir) EnvFile() string { return filepath.Join(d.path, envFile) }

// Real is the path of the directory without symbolic links, which is the same
// however it was named.
func (d *Dir) Real() string {
	if real, err := filepath.EvalSymlinks(d.path); err == nil {
		return real
	}
	return d.path
}

// PID is this process.
func (d *Dir) PID() int { return d.state.PID }

// Port is the one that was used here last, or 0.
func (d *Dir) Port() int { return d.state.Port }

// Reset removes the database. SQLite's own files next to it go after it: one of
// them without the database is harmless, and the database without them is not. The
// installation key goes last: it was the key of that database, and the next one gets
// a new one.
func (d *Dir) Reset() error {
	for _, more := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(d.Database() + more); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	if err := os.Remove(d.KeyFile()); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// KeyFile is where the installation key of the botcore dev of a directory is.
func KeyFile(dir string) string { return filepath.Join(dir, keyFile) }

// KeyFile is where the installation key of this botcore dev is.
func (d *Dir) KeyFile() string { return KeyFile(d.path) }

// Key reads the installation key of this botcore dev, and makes one at the first
// start, in a file that only its owner can read. Nobody has to choose or keep it:
// what it protects is in the same directory.
func (d *Dir) Key() (instkey.Key, error) {
	b, err := os.ReadFile(d.KeyFile())
	if err == nil {
		key, err := instkey.Parse(string(b))
		if err != nil {
			return instkey.Key{}, fmt.Errorf("%s: %w", d.KeyFile(), err)
		}
		return key, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return instkey.Key{}, err
	}
	key := instkey.New()
	// Whole or not at all, and never over a file: the directory is this process's.
	tmp, err := os.CreateTemp(d.path, ".botcore-key-*")
	if err != nil {
		return instkey.Key{}, err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if err := errors.Join(tmp.Chmod(0o600), write(tmp, key.Reveal()+"\n"), tmp.Sync(), tmp.Close()); err != nil {
		return instkey.Key{}, err
	}
	if err := os.Link(tmp.Name(), d.KeyFile()); err != nil {
		return instkey.Key{}, err
	}
	return key, nil
}

func write(f *os.File, text string) error {
	_, err := f.WriteString(text)
	return err
}

// Serving notes where botcore dev serves, and writes the lines, of the form
// NAME=value, to the file of variables.
func (d *Dir) Serving(url string, port int, lines []string) error {
	d.state.URL, d.state.Port = url, port
	var text []byte
	for _, l := range lines {
		text = append(append(text, l...), '\n')
	}
	if err := replace(d.EnvFile(), text); err != nil {
		return err
	}
	return d.note()
}

// note writes the state into the file of the lock. The others can read it there
// although it is locked, also on Windows: see lock.
func (d *Dir) note() error {
	b, err := json.Marshal(d.state)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if _, err := d.lock.WriteAt(b, 0); err != nil {
		return err
	}
	return d.lock.Truncate(int64(len(b)))
}

// ignored are the names of botcore dev's own files, and no pattern that others could
// fit. The directory can be one that becomes a project later, whose files git must
// see.
const ignored = "/" + lockFile + "\n/" + databaseFile + "\n/" + databaseFile + "-wal\n/" + databaseFile + "-shm\n/" + databaseFile + "-journal\n/" +
	envFile + "\n/" + keyFile + "\n/.botcore-*\n"

// ignore keeps the directory out of git.
func (d *Dir) ignore() error {
	f, err := os.OpenFile(filepath.Join(d.path, ".gitignore"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	text := ignored
	// Only the usual directory's hides itself too. In any other, somebody can want to
	// add to it.
	if filepath.Base(d.path) == config.DevDir {
		text = "/.gitignore\n" + text
	}
	_, err = f.WriteString(text)
	return errors.Join(err, f.Close())
}

// Last reads what the last one in the directory said. It is the zero State if
// there was none.
func Last(path string) (State, error) {
	var s State
	var err error
	// It may be about to be written.
	for range 20 {
		var b []byte
		if b, err = os.ReadFile(filepath.Join(path, lockFile)); errors.Is(err, fs.ErrNotExist) {
			return State{}, nil
		}
		if err == nil {
			s = State{}
			if err = json.Unmarshal(b, &s); err == nil {
				return s, nil
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return State{}, fmt.Errorf("can't read %s: %w", filepath.Join(path, lockFile), err)
}

// replace writes a file so that nobody reads half of it.
func replace(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".botcore-*")
	if err != nil {
		return err
	}
	next := f.Name()
	_, err = f.Write(data)
	if err = errors.Join(err, f.Chmod(0o644), f.Close()); err != nil {
		return errors.Join(err, os.Remove(next))
	}
	err = os.Rename(next, path)
	for range 20 { // on Windows, not while somebody reads the old one
		if err == nil {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
		err = os.Rename(next, path)
	}
	return errors.Join(err, os.Remove(next))
}
