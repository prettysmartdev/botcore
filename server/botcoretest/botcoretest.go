// Package botcoretest gives the tests of a program a real botcore: an embedded
// one in the test's own process, on a SQLite file that is gone after the test.
// It needs no other program, no port and no set-up:
//
//	bc := botcoretest.Start(t, server.Options{})
//	go runtime.Run(t.Context(), runtime.Config{Handler: bc.Handler(), Runtimes: ...})
//	c := client.New(client.Config{Handler: bc.Handler()})
//
// A program that connects over the network, such as a runner in a process of its
// own, gets a URL and a token from Listen.
//
// To test a runtime alone, without a botcore, there is package
// github.com/prettysmartdev/botcore/sdk/runtime/runtimetest. Only tests may
// import this package.
package botcoretest

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/installation"
)

// Botcore is one botcore that runs until the test is over.
type Botcore struct {
	t     testing.TB
	bc    *server.Server
	token string
	log   *output

	stop    context.CancelFunc
	stopped chan struct{}
	err     error // of Run; read it after stopped

	ending sync.Once
	mu     sync.Mutex
	over   bool         // after Stop
	srv    *http.Server // nil until Listen
	url    string
}

// Start migrates a database and starts a botcore on it. The test fails at once if
// that isn't possible. When the test ends, botcore stops, and the test fails if
// it stopped before or didn't stop well.
//
// The options are those of an embedded botcore, and an empty Options is fine:
//
//   - Without DatabaseURL, the database is a new SQLite file in a directory of
//     the test. A BOTCORE_DATABASE_URL from Getenv isn't used: with os.Getenv as
//     Getenv, a test would migrate and fill whatever database the shell names.
//   - Without Logger, the log goes to the test's output.
//   - Without a BOTCORE_TOKEN from Getenv, Listen makes a token.
//   - Without an InstallationKey, and without one in Getenv, it makes a key. A test
//     that starts several on one database gives all of them the same one.
//
// The settings have the defaults of "botcore serve". So a turn whose runner was
// killed waits for up to 30 seconds. A test that kills runners can set
// BOTCORE_LEASE_TTL to a few seconds. That is no default here, because a machine
// that stalls for longer would lose turns of runners that are alive.
func Start(t testing.TB, o server.Options) *Botcore {
	t.Helper()
	b := &Botcore{t: t, log: &output{to: t.Output()}, stopped: make(chan struct{})}
	given := o.Getenv
	if given == nil {
		given = func(string) string { return "" }
	}
	b.token = cmp.Or(given("BOTCORE_TOKEN"), rand.Text())
	o.Getenv = func(name string) string {
		switch name {
		case "BOTCORE_TOKEN":
			return b.token
		case "BOTCORE_DATABASE_URL":
			return ""
		}
		return given(name)
	}
	if o.DatabaseURL == "" {
		o.DatabaseURL = "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(b.log, nil))
	}
	if o.InstallationKey.IsZero() && given("BOTCORE_INSTALLATION_KEY") == "" && given("BOTCORE_INSTALLATION_KEY_FILE") == "" {
		o.InstallationKey = installation.NewKey()
	}
	if err := server.Migrate(t.Context(), o); err != nil {
		t.Fatalf("botcoretest: migrate: %v", err)
	}
	var err error
	if b.bc, err = server.New(t.Context(), o); err != nil {
		t.Fatalf("botcoretest: start: %v", err)
	}
	// Not the context of the test, which ends before the test's clean-up does.
	// What that still does needs botcore, such as a runner that stops.
	ctx, stop := context.WithCancel(context.Background())
	b.stop = stop
	go func() {
		defer close(b.stopped)
		b.err = b.bc.Run(ctx)
		if ctx.Err() == nil && b.err == nil {
			b.err = errors.New("it stopped by itself")
		}
	}()
	t.Cleanup(b.Stop)
	return b
}

// Handler is for the Handler field in the Config of the SDK's packages runtime
// and client, which then talk to botcore in memory. They need no token for it.
// Pass it as it is, without a wrapper.
func (b *Botcore) Handler() http.Handler { return b.bc.Handler() }

// Listen makes botcore answer on a free port of 127.0.0.1 too, and returns its
// URL and an admin token. If it is called again, it returns the same. After Stop
// it fails the test.
func (b *Botcore) Listen() (url, token string) {
	b.t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.over {
		b.t.Fatal("botcoretest: Listen after Stop: this botcore is gone")
	}
	if b.srv != nil {
		return b.url, b.token
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.t.Fatalf("botcoretest: listen: %v", err)
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true) // as "botcore serve" has it
	b.srv = &http.Server{Handler: b.bc.Handler(), Protocols: protocols, ReadHeaderTimeout: 10 * time.Second,
		ErrorLog: slog.NewLogLogger(slog.NewTextHandler(b.log, nil), slog.LevelWarn)}
	b.url = "http://" + ln.Addr().String()
	go func() { _ = b.srv.Serve(ln) }()
	return b.url, b.token
}

// Stop stops botcore and waits until its database is closed, and fails the test
// if something went wrong. The end of the test does it too. A test calls it to
// see what happens without a botcore, or to start another one on the same
// DatabaseURL.
//
// Stop a runner in the test's process first if the test goes on with its
// threads: it gives them up when it stops, and otherwise the next runner waits
// until the lease has run out.
func (b *Botcore) Stop() {
	b.t.Helper()
	b.ending.Do(func() {
		b.stop()
		<-b.stopped
		b.mu.Lock()
		defer b.mu.Unlock()
		b.over = true
		if b.srv != nil {
			_ = b.srv.Close() // Run has ended its calls
		}
		b.log.close()
		if b.err != nil {
			b.t.Errorf("botcoretest: botcore: %v", b.err)
		}
	})
}

// output passes a log on until botcore has stopped. A test's output must not be
// used after the test, and a call that was cut off may still log.
type output struct {
	mu sync.Mutex
	to io.Writer // nil once closed
}

func (o *output) Write(b []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.to == nil {
		return len(b), nil
	}
	return o.to.Write(b)
}

func (o *output) close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.to = nil
}
