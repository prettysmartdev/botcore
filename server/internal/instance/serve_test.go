package instance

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
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/command"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
)

// serving runs an instance on a new SQLite database until stop, and returns it
// and its log. If handler is there, it answers in place of botcore.
func serving(t *testing.T, env map[string]string, handler http.Handler, args ...string) (in *Instance, out *output, stop func()) {
	t.Helper()
	cfg, _, err := config.Resolve(append(args, "--listen=127.0.0.1:0"), func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	cfg.InstallationKey = dbtest.Key
	cfg.DatabaseURL = "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
	out = &output{}
	o := Options{App: command.AppOptions{Logger: out.log()}, Listen: true}
	if _, err := Open(t.Context(), cfg, o); err == nil || !strings.Contains(err.Error(), "botcore migrate") {
		t.Fatalf("before migrate: %v; want an error that says what to run", err)
	}
	var said bytes.Buffer
	if err := command.Migrate(t.Context(), cfg, &said); err != nil || !strings.Contains(said.String(), "version") {
		t.Fatalf("migrate: %v, and it printed %q", err, said.String())
	}
	if in, err = Open(t.Context(), cfg, o); err != nil {
		t.Fatal(err)
	}
	if handler != nil {
		in.srv.Handler = handler
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- in.Run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	await.Until(t, "it to serve", func() bool { return strings.Contains(out.String(), "botcore is serving") })
	return in, out, stop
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

func TestTLS(t *testing.T) {
	cert, key, roots := selfSigned(t)
	in, out, _ := serving(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(r.Proto)) }),
		"--tls-cert="+cert, "--tls-key="+key)
	addr := in.ln.Addr().String()
	if !regexp.MustCompile(`listen=` + regexp.QuoteMeta(addr) + ` tls=true`).MatchString(out.String()) {
		t.Errorf("it doesn't say that it serves TLS on %s:\n%s", addr, out)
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

	// What the HTTP server has to say is in the log like all else.
	await.Until(t, "the refused call to be logged", func() bool {
		return regexp.MustCompile(`level=WARN msg="http: TLS handshake error`).MatchString(out.String())
	})

	// Files that don't work stop it before it opens anything.
	for _, bad := range [][2]string{{cert + "x", key}, {cert, cert}} {
		cfg := config.Config{TLSCert: bad[0], TLSKey: bad[1]}
		if _, err := Open(t.Context(), cfg, Options{Listen: true}); !errors.Is(err, command.ErrConfig) || !strings.Contains(err.Error(), bad[0]) {
			t.Errorf("with %q: %v; want an ErrConfig that names the file", bad, err)
		}
	}
}

// Headers come before the token, so they have a limit for everyone.
func TestLimitsHeaders(t *testing.T) {
	in, _, _ := serving(t, nil, nil)
	get := func(size int) int {
		req, err := http.NewRequest("GET", "http://"+in.ln.Addr().String(), nil)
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

func TestWarnsOfAStaticToken(t *testing.T) {
	_, out, _ := serving(t, map[string]string{"BOTCORE_TOKEN": testToken}, nil)
	if log := out.String(); strings.Count(log, "BOTCORE_TOKEN is set") != 1 || strings.Contains(log, testToken) {
		t.Errorf("with a token in the environment, the log is\n%s", log)
	}
	_, out, _ = serving(t, nil, nil)
	if log := out.String(); strings.Contains(log, "BOTCORE_TOKEN is set") {
		t.Errorf("without one, it is\n%s", log)
	}
}

func TestLogsItsStartAndItsEnd(t *testing.T) {
	const none = "there is no token, so every call is refused"
	_, out, stop := serving(t, nil, nil)
	stop()
	log := out.String()
	at := func(text string) int { return strings.Index(log, text) }
	if at(none) < 0 || at("botcore is serving") < 0 || at("botcore is stopping") < at("botcore is serving") || at("botcore has stopped") < at("botcore is stopping") {
		t.Errorf("the log is\n%s", log)
	}
	if _, out, _ = serving(t, map[string]string{"BOTCORE_TOKEN": testToken}, nil); strings.Contains(out.String(), none) {
		t.Errorf("with a token in the environment, the log is\n%s", out)
	}
}

// Without a listener, only a program that takes calls from outside of itself
// needs a token.
func TestWarnsAnEmbeddedOneOfNoToken(t *testing.T) {
	for token, want := range map[string]int{"": 1, testToken: 0} {
		cfg, _, err := config.Resolve(nil, func(k string) string { return map[string]string{"BOTCORE_TOKEN": token}[k] })
		if err != nil {
			t.Fatal(err)
		}
		cfg.InstallationKey = dbtest.Key
		cfg.DatabaseURL = "sqlite:" + filepath.Join(t.TempDir(), "botcore.db")
		if err := command.Migrate(t.Context(), cfg, new(bytes.Buffer)); err != nil {
			t.Fatal(err)
		}
		out := &output{}
		in, err := Open(t.Context(), cfg, Options{App: command.AppOptions{Logger: out.log()}})
		if err != nil {
			t.Fatal(err)
		}
		warnings := func() int { return strings.Count(out.String(), "there is no token") }
		call := func(h http.Handler) { h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil)) }
		call(in.LocalHandler())
		if warnings() != 0 {
			t.Errorf("after a call in memory, the log is\n%s", out)
		}
		call(in.Handler())
		call(in.Handler())
		if warnings() != want {
			t.Errorf("after two calls from outside with the token %q, the log is\n%s", token, out)
		}
		ended, stop := context.WithCancel(t.Context())
		stop()
		if err := in.Run(ended); err != nil {
			t.Error(err)
		}
	}
}
