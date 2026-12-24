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
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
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
