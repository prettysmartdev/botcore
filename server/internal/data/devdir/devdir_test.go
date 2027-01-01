package devdir

import (
	"bufio"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// holdEnv has the test binary hold a directory until it is killed.
const holdEnv = "DEVDIR_TEST_HOLD"

func TestMain(m *testing.M) {
	if dir := os.Getenv(holdEnv); dir != "" {
		d, err := Take(dir)
		if err == nil {
			err = d.Serving("http://127.0.0.1:1234", 1234, nil)
		}
		if err != nil {
			os.Exit(3)
		}
		os.Stdout.WriteString("held\n")
		select {}
	}
	os.Exit(m.Run())
}

// The directory is one process's, others can read whose, and it is free as soon as
// that process is gone, without a chance to clean up.
func TestTake(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a project", ".botcore")
	other := exec.Command(os.Args[0])
	other.Env = append(os.Environ(), holdEnv+"="+dir)
	out, err := other.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Process.Kill() }()
	if line, err := bufio.NewReader(out).ReadString('\n'); line != "held\n" {
		t.Fatalf("the other process says %q, %v", line, err)
	}
	var running *RunningError
	if _, err := Take(dir); !errors.As(err, &running) || running.State != (State{PID: other.Process.Pid, URL: "http://127.0.0.1:1234", Port: 1234}) {
		t.Fatalf("while another process has it: %v, %+v", err, running)
	}
	if err := other.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = other.Wait()

	d, err := Take(dir)
	if err != nil {
		t.Fatalf("after the other process was killed: %v", err)
	}
	if d.Port() != 1234 {
		t.Errorf("the last port is %d", d.Port())
	}
	// It doesn't serve yet, and its URL isn't that of the last one.
	if s, err := Last(dir); err != nil || s != (State{PID: os.Getpid(), Port: 1234}) {
		t.Errorf("before it serves: %+v, %v", s, err)
	}
	if _, err := Take(dir); !errors.As(err, &running) {
		t.Errorf("twice in one process: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if d, err = Take(dir); err != nil {
		t.Fatalf("after Close: %v", err)
	}
	_ = d.Close()
}

func TestFiles(t *testing.T) {
	const names = "/dev.lock\n/dev.db\n/dev.db-wal\n/dev.db-shm\n/dev.db-journal\n/dev.env\n/dev.key\n/.botcore-*\n"
	dir := t.TempDir()
	if s, err := Last(dir); err != nil || s != (State{}) {
		t.Errorf("nobody was there, and Last says %+v, %v", s, err)
	}
	read := func(name string) string {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Error(err)
		}
		return string(b)
	}
	// What a program that was killed while it wrote left there doesn't matter.
	if err := os.WriteFile(filepath.Join(dir, "dev.lock"), []byte(`{"pid":1234567,"url":"http://127.0`), 0o644); err != nil {
		t.Fatal(err)
	}
	d, err := Take(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := read(".gitignore"); got != names {
		t.Errorf(".gitignore is %q", got)
	}
	usual := filepath.Join(dir, ".botcore")
	u, err := Take(usual)
	if err != nil {
		t.Fatal(err)
	}
	_ = u.Close()
	if got := read(filepath.Join(".botcore", ".gitignore")); got != "/.gitignore\n"+names {
		t.Errorf(".botcore/.gitignore is %q", got)
	}
	for _, port := range []int{80800, 1} {
		if err := d.Serving("http://127.0.0.1", port, []string{"A=1", "B=2"}); err != nil {
			t.Fatal(err)
		}
	}
	if got := read("dev.env"); got != "A=1\nB=2\n" {
		t.Errorf("dev.env is %q", got)
	}
	if s, err := Last(dir); err != nil || s.Port != 1 {
		t.Errorf("Last says %+v, %v", s, err)
	}

	for _, name := range []string{"dev.db", "dev.db-wal", "dev.db-shm"} {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 { // the second time there is nothing
		if err := d.Reset(); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"dev.db", "dev.db-wal", "dev.db-shm"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s after Reset: %v", name, err)
		}
	}
	read("dev.lock")
}

// It never takes over a directory with files of somebody else.
func TestTakeForeign(t *testing.T) {
	put := func(dir string, files map[string]string) {
		t.Helper()
		for name, text := range files {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	same := func(what, dir string, files map[string]string) {
		t.Helper()
		found, err := os.ReadDir(dir)
		if err != nil || len(found) != len(files) {
			t.Errorf("%s: it now has %v, %v", what, found, err)
		}
		for name, text := range files {
			if b, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(b) != text {
				t.Errorf("%s: %s is now %q, %v", what, name, b, err)
			}
		}
	}
	for what, files := range map[string]map[string]string{
		"a project":        {"dev.env": "MINE=1\n", "main.go": "package main\n"},
		"a lock of others": {"dev.lock": "locked by me\n"},
	} {
		dir := t.TempDir()
		put(dir, files)
		if _, err := Take(dir); !errors.Is(err, ErrForeign) {
			t.Errorf("%s: %v", what, err)
		}
		same(what, dir, files)
	}

	// A link is the directory that it leads to, with the same rule and the same lock.
	real, links := t.TempDir(), t.TempDir()
	link := filepath.Join(links, ".botcore")
	if err := os.Symlink(real, link); err != nil {
		t.Skip("no symbolic links here:", err)
	}
	d, err := Take(link)
	if err != nil {
		t.Fatal(err)
	}
	var running *RunningError
	if _, err := Take(real); !errors.As(err, &running) {
		t.Errorf("the directory behind the link, which is taken: %v", err)
	}
	if want, _ := filepath.EvalSymlinks(real); d.Real() != want {
		t.Errorf("it is %s; want %s", d.Real(), want)
	}
	_ = d.Close()
	project := map[string]string{"main.go": "package main\n"}
	other := t.TempDir()
	put(other, project)
	link = filepath.Join(links, "other")
	if err := os.Symlink(other, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Take(link); !errors.Is(err, ErrForeign) {
		t.Errorf("a link to a project: %v", err)
	}
	same("behind a link", other, project)

	// A link in the place of one of the files leads to a file of somebody else.
	for _, name := range []string{"dev.lock", "dev.db", "dev.env"} {
		dir, precious := t.TempDir(), map[string]string{"precious": `{"pid":1}`}
		away := t.TempDir()
		put(away, precious)
		if name != "dev.lock" {
			put(dir, map[string]string{"dev.lock": ""})
		}
		if err := os.Symlink(filepath.Join(away, "precious"), filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
		if _, err := Take(dir); !errors.Is(err, ErrNoFile) {
			t.Errorf("%s is a link: %v", name, err)
		}
		same(name, away, precious)
	}
}
