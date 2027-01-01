package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/cli"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/instance"
)

// buffer is a bytes.Buffer for many goroutines.
type buffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *buffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// program is a run of the binary's commands.
type program struct {
	out, log buffer
	exit     chan int
	stop     context.CancelFunc
}

func start(t *testing.T, env map[string]string, change func(*cli.Env), args ...string) *program {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	p := &program{exit: make(chan int, 1), stop: stop}
	e := cli.Env{Args: args, Getenv: func(k string) string { return env[k] }, Stdout: &p.out, Stderr: &p.log, Open: new(binary).open, Probe: instance.Probe}
	for k, v := range env {
		e.Environ = append(e.Environ, k+"="+v)
	}
	if change != nil {
		change(&e)
	}
	go func() { p.exit <- cli.Run(ctx, e) }()
	return p
}

func (p *program) wait(t *testing.T) int {
	t.Helper()
	defer func() {
		if t.Failed() {
			t.Logf("its log:\n%s", p.log.String())
		}
	}()
	return await.Get(t, "it to end", p.exit)
}

// serves waits until it serves, and fails the test if it ends instead.
func (p *program) serves(t *testing.T) {
	t.Helper()
	p.until(t, "it to serve", func() bool { return strings.Contains(p.log.String(), "is serving") })
}

func (p *program) until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	await.Until(t, what, func() bool {
		select {
		case exit := <-p.exit:
			t.Fatalf("exit %d:\n%s", exit, p.log.String())
		default:
		}
		return ok()
	})
}

// end stops it as Ctrl-C does.
func (p *program) end(t *testing.T) {
	t.Helper()
	p.stop()
	if exit := p.wait(t); exit != 0 {
		t.Errorf("exit %d:\n%s", exit, p.log.String())
	}
}

func run(t *testing.T, env map[string]string, args ...string) (int, string, string) {
	t.Helper()
	p := start(t, env, nil, args...)
	exit := p.wait(t)
	return exit, p.out.String(), p.log.String()
}

// dev starts "botcore dev --json" and waits until it serves.
func dev(t *testing.T, dir string, args ...string) (*program, command.DevInfo) {
	t.Helper()
	p := start(t, nil, nil, append([]string{"dev", "--json", "--dir", dir}, args...)...)
	p.until(t, "it to say where it is", func() bool { return strings.HasSuffix(p.out.String(), "\n") })
	var d command.DevInfo
	if err := json.Unmarshal([]byte(p.out.String()), &d); err != nil {
		t.Fatal(err)
	}
	return p, d
}

func TestDevRefusals(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dev")
	for name, tc := range map[string]struct {
		args []string
		says string
	}{
		"other machines":  {[]string{"--listen", "192.0.2.1"}, "--unsafe-listen"},
		"every address":   {[]string{"--listen", "0.0.0.0"}, "--unsafe-listen"},
		"every address 6": {[]string{"--listen=::"}, "--unsafe-listen"},
		"mapped":          {[]string{"--listen=::ffff:192.0.2.1"}, "--unsafe-listen"},
		"a name":          {[]string{"--listen", "example.com"}, "no IP address"},
		"with a port":     {[]string{"--listen", "127.0.0.1:80"}, "--port"},
		"no port":         {[]string{"--port", "70000"}, "no port"},
		"reset postgres":  {[]string{"--reset", "--postgres", "postgres://localhost/x"}, "--reset"},
		"another db":      {[]string{"--postgres", "sqlite:x"}, "postgres://"},
		"empty":           {[]string{"--postgres="}, "--postgres is empty"},
		"argument":        {[]string{"now"}, "now"},
	} {
		exit, out, log := run(t, nil, append([]string{"dev", "--dir", dir}, tc.args...)...)
		if exit != 2 || out != "" || !strings.Contains(log, tc.says) {
			t.Errorf("%s: exit %d, %q, %q", name, exit, out, log)
		}
	}
	if _, err := os.Stat(dir); err == nil {
		t.Error("a refused start made the directory")
	}
	if exit, _, log := run(t, map[string]string{"BOTCORE_TOKEN": config.DevToken, "BOTCORE_DATABASE_URL": "sqlite:x"}, "serve"); exit != 2 || !strings.Contains(log, "botcore dev") {
		t.Errorf("serve with the token of dev mode: exit %d, %q", exit, log)
	}
}

func TestDev(t *testing.T) {
	a, b := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")
	first, at := dev(t, a)
	defer first.stop()
	second, other := dev(t, b)
	if at.Database != filepath.Join(a, "dev.db") || at.EnvFile != filepath.Join(a, "dev.env") {
		t.Errorf("the files are %s and %s", at.Database, at.EnvFile)
	}
	if at.URL == other.URL || at.Token != config.DevToken {
		t.Errorf("two projects: %+v and %+v", at, other)
	}
	if env, err := os.ReadFile(at.EnvFile); err != nil || string(env) != "BOTCORE_URL="+at.URL+"\nBOTCORE_TOKEN="+config.DevToken+"\n" {
		t.Errorf("the variables: %q, %v", env, err)
	}
	exit, _, log := run(t, nil, "dev", "--dir", a)
	if exit != 1 || !strings.Contains(log, at.URL) || !strings.Contains(log, strconv.Itoa(at.PID)) || !strings.Contains(log, "Fix: ") {
		t.Errorf("a second one for a directory: exit %d, %q", exit, log)
	}
	port := at.URL[strings.LastIndex(at.URL, ":")+1:]
	if exit, _, log := run(t, nil, "dev", "--dir", filepath.Join(t.TempDir(), "c"), "--port", port); exit != 1 || !strings.Contains(log, port) || !strings.Contains(log, "Fix: ") {
		t.Errorf("a port that is taken: exit %d, %q", exit, log)
	}

	// The project keeps its port, and gets another one while that is taken.
	first.end(t)
	first, again := dev(t, a)
	if again.URL != at.URL && instance.Probe(t.Context(), at.URL, at.Token).Other != nil { // else a botcore of another test took it
		t.Errorf("it was at %s, and now is at %s", at.URL, again.URL)
	}
	first.end(t)
	at, port = again, again.URL[strings.LastIndex(again.URL, ":")+1:]
	// If this fails, somebody else has it already, which does as well.
	if ln, err := net.Listen("tcp", "127.0.0.1:"+port); err == nil {
		defer ln.Close()
	}
	first, again = dev(t, a)
	if again.URL == at.URL {
		t.Errorf("it is at %s, which another program has", again.URL)
	}
	first.end(t)
	second.end(t)
}

// Everybody knows the token, so a page in a browser must not get in with it.
func TestDevRefusesBrowsers(t *testing.T) {
	p, at := dev(t, filepath.Join(t.TempDir(), "dev"))
	defer p.end(t)
	for origin, want := range map[string]int{"": 404, "http://example.com": 403, "null": 403, at.URL: 403} {
		r, err := http.NewRequest("POST", at.URL+"/botcore.v1.ClientService/ListEvents", strings.NewReader(`{"threadId":"00000000-0000-0000-0000-000000000000"}`))
		if err != nil {
			t.Fatal(err)
		}
		r.Header = http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer " + at.Token}, "Botcore-Protocol-Version": {"2"}}
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if res.StatusCode != want {
			t.Errorf("from %q: %d, %s", origin, res.StatusCode, body)
		}
	}
}

func alter(t *testing.T, file, statement string) {
	t.Helper()
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(statement)
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
}

func TestDevSchema(t *testing.T) {
	for name, tc := range map[string]struct{ change, says string }{
		"newer": {`INSERT INTO botcore_schema (version, applied_at) VALUES (99999, 0)`, "at least as new"},
		"older": {`DELETE FROM botcore_schema; INSERT INTO botcore_schema (version, applied_at) VALUES (107, 0)`, "--reset"},
	} {
		dir := filepath.Join(t.TempDir(), "dev")
		p, _ := dev(t, dir)
		p.end(t)
		alter(t, filepath.Join(dir, "dev.db"), tc.change)
		exit, _, log := run(t, nil, "dev", "--dir", dir)
		if exit != 1 || !strings.Contains(log, tc.says) || !strings.Contains(log, "--reset") {
			t.Errorf("%s: exit %d, %q", name, exit, log)
		}
		if exit, out, _ := run(t, nil, "doctor", "--dir", dir); exit != 1 || !strings.Contains(out, "failed   schema") || !strings.Contains(out, "--reset") || strings.Contains(out, "a newer botcore") != (name == "newer") {
			t.Errorf("%s: doctor exits with %d:\n%s", name, exit, out)
		}
		p, _ = dev(t, dir, "--reset")
		p.end(t)
	}
}

func TestDevLocked(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dev")
	p, _ := dev(t, dir)
	p.end(t)
	db, err := sql.Open("sqlite", filepath.Join(dir, "dev.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, s := range []string{"PRAGMA locking_mode = EXCLUSIVE", "BEGIN EXCLUSIVE"} {
		if _, err := conn.ExecContext(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	if exit, _, log := run(t, nil, "dev", "--dir", dir); exit != 1 || !strings.Contains(log, "another program has the SQLite file locked") {
		t.Errorf("exit %d, %q", exit, log)
	}
}

// The view gets a botcore that works, and the log while it runs.
func TestDevView(t *testing.T) {
	var log buffer
	failure := errors.New("the view broke")
	for name, tc := range map[string]struct {
		args  []string
		ends  error
		exit  int
		shown bool
	}{
		"closed": {nil, nil, 0, true},
		"broken": {nil, failure, 1, true},
		"no tui": {[]string{"--no-tui"}, nil, 0, false},
		"json":   {[]string{"--json"}, nil, 0, false},
		"dumb":   {nil, nil, 0, false},
	} {
		shown := make(chan struct{})
		p := start(t, map[string]string{"TERM": name}, func(e *cli.Env) {
			e.Terminal = true
			e.View = func(ctx context.Context, v cli.View) error {
				defer close(shown)
				v.Logs(&log)
				if got := instance.Probe(ctx, v.URL, v.Token); got != (command.Probed{}) {
					t.Errorf("%s: %+v", name, got)
				}
				return tc.ends
			}
		}, append([]string{"dev", "--dir", filepath.Join(t.TempDir(), "dev")}, tc.args...)...)
		if !tc.shown {
			p.serves(t)
			p.end(t)
			select {
			case <-shown:
				t.Errorf("%s: it had a view", name)
			default:
			}
			continue
		}
		if exit := p.wait(t); exit != tc.exit {
			t.Errorf("%s: exit %d", name, exit)
		}
		if got := p.log.String(); !strings.Contains(got, "botcore has stopped") || tc.ends != nil && !strings.Contains(got, failure.Error()) {
			t.Errorf("%s: after the view, the terminal has %q", name, got)
		}
	}
}

func TestDoctor(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dev")
	check := func(what string, env map[string]string, exit int, want map[string]string, args ...string) {
		t.Helper()
		got, out, log := run(t, env, append([]string{"doctor", "--json", "--dir", dir}, args...)...)
		var report struct {
			OK     bool
			Checks []command.Check
		}
		if err := json.Unmarshal([]byte(out), &report); err != nil {
			t.Errorf("%s: %v, %q, %q", what, err, out, log)
			return
		}
		statuses := map[string]string{}
		for _, c := range report.Checks {
			statuses[c.Name] = c.Status
			if c.Status == command.CheckFailed && c.Fix == "" {
				t.Errorf("%s: %s failed without advice", what, c.Name)
			}
		}
		if got != exit || report.OK != (exit == 0) || fmt.Sprint(statuses) != fmt.Sprint(want) {
			t.Errorf("%s: exit %d, %s", what, got, out)
		}
	}
	const ok, failed, skipped = command.CheckOK, command.CheckFailed, command.CheckSkipped
	all := func(database, schema, clock, key, port, client, runner string) map[string]string {
		// The database of dev mode is SQLite, which has one instance and no bus between several.
		return map[string]string{"database": database, "schema": schema, "clock": clock, "key": key, "bus": skipped, "port": port, "client": client, "runner": runner}
	}
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	nobody := free.Addr().String()
	_ = free.Close()

	check("before the first start", map[string]string{"BOTCORE_LISTEN": nobody}, 1, all(failed, skipped, skipped, failed, ok, skipped, skipped))
	p, at := dev(t, dir)
	check("while it runs", nil, 0, all(ok, ok, ok, ok, ok, ok, ok))
	check("a wrong token", map[string]string{"BOTCORE_TOKEN": "wrong-wrong-wrong"}, 1, all(ok, ok, ok, ok, ok, failed, failed))
	check("no token", map[string]string{"BOTCORE_URL": at.URL}, 1, all(ok, ok, ok, ok, ok, failed, skipped))
	db := map[string]string{"BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(dir, "dev.db"), "BOTCORE_INSTALLATION_KEY_FILE": filepath.Join(dir, "dev.key")}
	// Also in a shell that has the variables of dev.env.
	db["BOTCORE_URL"], db["BOTCORE_TOKEN"] = at.URL, at.Token
	check("with the variables", db, 0, all(ok, ok, ok, ok, ok, ok, ok))
	for kind, args := range map[string][]string{"service": {"--scope=a", "--verbs=read"}, "runner": {"--runtime=a", "--tenant=a"}} {
		exit, token, log := run(t, db, append([]string{"token", "create", kind}, args...)...)
		if exit != 0 {
			t.Fatal(log)
		}
		want := all(ok, ok, ok, ok, ok, ok, skipped)
		if kind == "runner" {
			want = all(ok, ok, ok, ok, ok, skipped, ok)
		}
		check("a token for a "+kind, map[string]string{"BOTCORE_TOKEN": strings.TrimSpace(token)}, 0, want, "--url", at.URL)
	}
	if exit, _, log := run(t, nil, "doctor", "--url", "ftp://x"); exit != 2 || !strings.Contains(log, "http://") {
		t.Errorf("a bad URL: exit %d, %q", exit, log)
	}
	p.end(t)
	check("after it", nil, 0, all(ok, ok, ok, ok, ok, skipped, skipped))
	check("a URL where nobody is", nil, 1, all(ok, ok, ok, ok, failed, skipped, skipped), "--url", "http://"+nobody)

	page := &http.Server{Handler: http.NotFoundHandler()}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = page.Serve(ln) }()
	defer page.Close()
	check("another program", map[string]string{"BOTCORE_LISTEN": ln.Addr().String()}, 1, all(failed, skipped, skipped, failed, failed, skipped, skipped), "--dir", t.TempDir())
}

func TestVersion(t *testing.T) {
	for _, args := range [][]string{{"version", "--json"}, {"--version", "--json"}} {
		// It is asked for where nothing else works, so a wrong variable doesn't matter.
		build := command.BuildOf("v1.2.3", "abc", nil)
		p := start(t, map[string]string{"BOTCORE_NOPE": "1"}, func(e *cli.Env) { e.Build = build }, args...)
		exit := p.wait(t)
		want := fmt.Sprintf(`{"version":"v1.2.3","commit":"abc","schema_version":%d,"protocol_version":%s}`, build.Schema, build.Protocol)
		if exit != 0 || strings.Join(strings.Fields(p.out.String()), "") != want {
			t.Errorf("%q: exit %d, %s%s", args, exit, p.out.String(), p.log.String())
		}
	}
}

// It takes no directory with files that it didn't make.
func TestDevForeignDirectory(t *testing.T) {
	dir := t.TempDir()
	mine := filepath.Join(dir, "dev.env")
	if err := os.WriteFile(mine, []byte("MINE=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	exit, _, log := run(t, nil, "dev", "--dir", dir)
	if exit != 1 || !strings.Contains(log, "other files") || !strings.Contains(log, "Fix: ") {
		t.Errorf("exit %d, %q", exit, log)
	}
	if b, err := os.ReadFile(mine); err != nil || string(b) != "MINE=1\n" {
		t.Errorf("the file is now %q, %v", b, err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 1 {
		t.Errorf("it left %v, %v", left, err)
	}
}

// With --stop-with-stdin, botcore stops in order when its input closes. Without it,
// the input doesn't matter.
func TestDevStopsWithStdin(t *testing.T) {
	in, hold := io.Pipe()
	defer hold.Close()
	p := start(t, nil, func(e *cli.Env) {
		e.Stdin, e.Terminal = in, true
		e.View = func(context.Context, cli.View) error { return errors.New("a view, although nobody can type") }
	}, "dev", "--stop-with-stdin", "--dir", filepath.Join(t.TempDir(), "dev"))
	p.serves(t)
	// The second one shows that it goes on after the first.
	for range 2 {
		wrote := make(chan struct{})
		go func() {
			defer close(wrote)
			_, _ = hold.Write([]byte("what is written there doesn't matter\n"))
		}()
		await.Get(t, "its input to be read", wrote)
	}
	select {
	case exit := <-p.exit:
		t.Fatalf("it stopped with %d before its input closed:\n%s", exit, p.log.String())
	default:
	}
	_ = hold.Close()
	if exit := p.wait(t); exit != 0 || !strings.Contains(p.log.String(), "botcore has stopped") {
		t.Errorf("exit %d:\n%s", exit, p.log.String())
	}

	unread := &closedInput{}
	p = start(t, nil, func(e *cli.Env) { e.Stdin = unread }, "dev", "--dir", filepath.Join(t.TempDir(), "dev"))
	p.serves(t)
	p.end(t)
	if unread.asked.Load() {
		t.Error("without the flag it reads its input")
	}
}

// closedInput is an input that has ended, and knows whether somebody has seen that.
type closedInput struct{ asked atomic.Bool }

func (c *closedInput) Read([]byte) (int, error) {
	c.asked.Store(true)
	return 0, io.EOF
}

// An input that was closed all along, and one that is a terminal, are mistakes.
func TestDevStdinRefused(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dev")
	p := start(t, nil, func(e *cli.Env) { e.Stdin = strings.NewReader("") }, "dev", "--stop-with-stdin", "--dir", dir)
	if exit := p.wait(t); exit != 1 || !strings.Contains(p.log.String(), "the standard input was closed before") ||
		!strings.Contains(p.log.String(), "Fix: ") || strings.Contains(p.log.String(), "context canceled") {
		t.Errorf("a closed input: exit %d, %q", exit, p.log.String())
	}
	p = start(t, nil, func(e *cli.Env) { e.Stdin, e.InputTerminal = strings.NewReader(""), true }, "dev", "--stop-with-stdin", "--dir", dir)
	if exit := p.wait(t); exit != 2 || !strings.Contains(p.log.String(), "is a terminal") || !strings.Contains(p.log.String(), "Ctrl-C") {
		t.Errorf("a terminal: exit %d, %q", exit, p.log.String())
	}
}

// A project that lost its lock file is told how to get its threads back.
func TestDevLostLock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dev")
	p, _ := dev(t, dir)
	p.end(t)
	lock := filepath.Join(dir, "dev.lock")
	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	exit, _, log := run(t, nil, "dev", "--dir", dir)
	if exit != 1 || !strings.Contains(log, "make an empty file "+lock) || strings.Contains(log, filepath.Join(dir, "dev")+string(filepath.Separator)+"dev") {
		t.Errorf("exit %d, %q", exit, log)
	}
	if err := os.WriteFile(lock, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	p, _ = dev(t, dir)
	p.end(t)
}

// What else is wrong is still said when the input is closed too.
func TestDevStdinHidesNoError(t *testing.T) {
	project := t.TempDir()
	if err := os.WriteFile(filepath.Join(project, "main.go"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	busy := filepath.Join(t.TempDir(), "dev")
	first, _ := dev(t, busy)
	defer first.end(t)
	for want, dir := range map[string]string{"other files": project, "already running": busy} {
		for range 5 { // it can close before that is found and after
			p := start(t, nil, func(e *cli.Env) { e.Stdin = strings.NewReader("") }, "dev", "--stop-with-stdin", "--dir", dir)
			if exit := p.wait(t); exit != 1 || !strings.Contains(p.log.String(), want) {
				t.Errorf("exit %d, %q; want %q", exit, p.log.String(), want)
			}
		}
	}
}
