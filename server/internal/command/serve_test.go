package command

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
)

// Migrate and Serve do the same on both databases. Package database tests
// that; this is their own part.
func TestMigrateAndServe(t *testing.T) {
	cfg, _, err := ResolveConfig([]string{"--listen=127.0.0.1:0"}, func(k string) string {
		return map[string]string{"BOTCORE_TOKEN": testToken,
			"BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	served := false
	serve := func() error {
		return Serve(ctx, cfg, func(*Commands, *Access) http.Handler {
			served = true
			stop()
			return http.NotFoundHandler()
		}, slog.New(slog.DiscardHandler))
	}
	if err := serve(); err == nil || served || !strings.Contains(err.Error(), "botcore migrate") {
		t.Fatalf("serve before migrate: %v; want an error that says what to run", err)
	}
	var out bytes.Buffer
	if err := Migrate(ctx, cfg, &out); err != nil || !strings.Contains(out.String(), "version") {
		t.Fatalf("migrate: %v, and it printed %q", err, out.String())
	}
	if err := serve(); err != nil || !served {
		t.Fatalf("serve: %v", err)
	}
}

// selfSigned writes a new certificate for 127.0.0.1 and its key.
func selfSigned(t *testing.T) (cert, key string, roots *x509.CertPool) {
	t.Helper()
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	c := &x509.Certificate{SerialNumber: big.NewInt(1), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, c, c, private.Public(), private)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, typ string, der []byte) string {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots = x509.NewCertPool()
	roots.AddCert(parsed)
	return write("cert.pem", "CERTIFICATE", der), write("key.pem", "PRIVATE KEY", pkcs8), roots
}

// lines passes on what a logger writes, a line at a time.
type lines chan string

func (l lines) Write(p []byte) (int, error) { l <- string(p); return len(p), nil }

func TestServeTLS(t *testing.T) {
	cert, key, roots := selfSigned(t)
	cfg, _, err := ResolveConfig([]string{"--listen=127.0.0.1:0", "--tls-cert=" + cert, "--tls-key=" + key}, func(k string) string {
		return map[string]string{"BOTCORE_DATABASE_URL": "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(t.Context(), cfg, new(bytes.Buffer)); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	log, done := make(lines, 100), make(chan error, 1)
	go func() {
		done <- Serve(ctx, cfg, func(*Commands, *Access) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(r.Proto)) })
		}, slog.New(slog.NewTextHandler(log, nil)))
	}()
	addr := ""
	for addr == "" {
		select {
		case line := <-log:
			if m := regexp.MustCompile(`listen=(\S+) tls=true`).FindStringSubmatch(line); m != nil {
				addr = m[1]
			}
		case err := <-done:
			t.Fatalf("Serve: %v", err)
		case <-time.After(30 * time.Second):
			t.Fatal("it doesn't say where it serves")
		}
	}
	for want, http2 := range map[string]bool{"HTTP/1.1": false, "HTTP/2.0": true} {
		tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, ForceAttemptHTTP2: http2}
		resp, err := (&http.Client{Transport: tr, Timeout: 30 * time.Second}).Get("https://" + addr)
		if err != nil {
			t.Fatal(err)
		}
		var body bytes.Buffer
		_, err = body.ReadFrom(resp.Body)
		resp.Body.Close()
		tr.CloseIdleConnections()
		if err != nil || body.String() != want {
			t.Errorf("over TLS the server saw %q, %v; want %s", &body, err, want)
		}
	}
	// The same port answers nothing without TLS.
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Get("http://" + addr)
	if err == nil {
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("without TLS: %s", resp.Status)
		}
	}
	stop()
	if err := <-done; err != nil {
		t.Errorf("Serve ended with %v", err)
	}

	// Files that don't work stop it before it serves.
	for _, bad := range [][2]string{{cert + "x", key}, {cert, cert}} {
		cfg.TLSCert, cfg.TLSKey = bad[0], bad[1]
		if err := Serve(t.Context(), cfg, nil, slog.New(slog.DiscardHandler)); !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), bad[0]) {
			t.Errorf("with %q: %v; want an ErrConfig that names the file", bad, err)
		}
	}
}

// output is a log that a test reads while it is written.
type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

func (o *output) log() *slog.Logger { return slog.New(slog.NewTextHandler(o, nil)) }

// await waits until the log has text, and returns all of it.
func (o *output) await(t *testing.T, text string) string {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		s := o.String()
		if strings.Contains(s, text) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("the log has no %q:\n%s", text, s)
		}
	}
}

// serving runs Serve on a new SQLite database until stop, and returns its
// address and its log.
func serving(t *testing.T, env map[string]string) (addr string, out *output, stop func()) {
	t.Helper()
	cfg, _, err := ResolveConfig([]string{"--listen=127.0.0.1:0"}, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	cfg.DatabaseURL = "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
	if err := Migrate(t.Context(), cfg, new(bytes.Buffer)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	out = &output{}
	done := make(chan error, 1)
	go func() {
		done <- Serve(ctx, cfg, func(*Commands, *Access) http.Handler { return http.NotFoundHandler() }, out.log())
	}()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	log := out.await(t, "botcore is serving")
	return regexp.MustCompile(`listen=(\S+)`).FindStringSubmatch(log)[1], out, stop
}

// Headers come before the token, so they have a limit for everyone.
func TestServeLimitsHeaders(t *testing.T) {
	addr, _, _ := serving(t, nil)
	get := func(size int) int {
		req, err := http.NewRequest("GET", "http://"+addr, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Filler", strings.Repeat("x", size))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
		return res.StatusCode
	}
	if got := get(10 << 10); got != http.StatusNotFound {
		t.Errorf("10 KiB of headers: %d", got)
	}
	if got := get(100 << 10); got != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("100 KiB of headers: %d", got)
	}
}

func TestServeWarnsOfAStaticToken(t *testing.T) {
	_, out, _ := serving(t, map[string]string{"BOTCORE_TOKEN": testToken})
	if log := out.String(); strings.Count(log, "BOTCORE_TOKEN is set") != 1 || strings.Contains(log, testToken) {
		t.Errorf("with a token in the environment, the log is\n%s", log)
	}
	_, out, _ = serving(t, nil)
	if log := out.String(); strings.Contains(log, "BOTCORE_TOKEN is set") {
		t.Errorf("without one, it is\n%s", log)
	}
}

func TestServeLogsItsStartAndItsEnd(t *testing.T) {
	const none = "every call is refused"
	_, out, stop := serving(t, nil)
	stop()
	log := out.String()
	at := func(text string) int { return strings.Index(log, text) }
	if at(none) < 0 || at("botcore is serving") < 0 || at("botcore is stopping") < at("botcore is serving") || at("botcore has stopped") < at("botcore is stopping") {
		t.Errorf("the log is\n%s", log)
	}
	if _, out, _ = serving(t, map[string]string{"BOTCORE_TOKEN": testToken}); strings.Contains(out.String(), none) {
		t.Errorf("with a token in the environment, the log is\n%s", out)
	}
}

// A token in the database is enough, but not one that was revoked.
func TestWarningWithoutTokens(t *testing.T) {
	r := newAccessRig(t)
	out := &output{}
	r.app.log = out.log()
	warns := func() bool {
		before := len(out.String())
		r.app.warnWithoutToken(t.Context(), Config{})
		return len(out.String()) > before
	}
	if !warns() {
		t.Error("no warning without any token")
	}
	id, _ := r.create(NewToken{Kind: "admin"})
	if warns() {
		t.Error("a warning though there is a token")
	}
	if _, e := r.tok.Revoke(t.Context(), Local(), id); e != nil {
		t.Fatal(e)
	}
	if !warns() {
		t.Error("no warning with only a revoked token")
	}
}

func TestRunnersAreLogged(t *testing.T) {
	r := newAccessRig(t)
	out := &output{}
	r.app.Commands.log = out.log()
	id, token := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	_, done := r.work(r.identify(token), "r1", 3, "agent")
	log := out.await(t, "a runner has connected")
	for _, want := range []string{"runner=r1", "token=" + id, "runtimes=[agent]", "tenants=[acme]", "max_turns=3"} {
		if !strings.Contains(log, want) {
			t.Errorf("the line doesn't have %q: %s", want, log)
		}
	}
	if _, e := r.tok.Revoke(t.Context(), Local(), id); e != nil {
		t.Fatal(e)
	}
	<-done
	log = out.await(t, "a runner has left")
	if !strings.Contains(log, `why="the token was revoked"`) || strings.Contains(log, token) {
		t.Errorf("the log is\n%s", log)
	}
}

// A raise that can't get the lock says that it did nothing and what to do.
func TestRaiseThatCannotLock(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `LOCK TABLE events IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	cfg := Config{DatabaseURL: db.URL, DBLockTimeout: time.Second}
	err = RaiseGeneration(t.Context(), cfg, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "nothing was changed") || !strings.Contains(err.Error(), "run it again") {
		t.Errorf("%v; want it to say that nothing was changed and to run it again", err)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := RaiseGeneration(t.Context(), cfg, io.Discard); err != nil {
		t.Errorf("once the lock is free: %v", err)
	}
}
