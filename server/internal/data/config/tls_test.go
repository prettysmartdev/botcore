package config

import (
	"bytes"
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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// A renewed certificate is used without a restart. While the files don't fit
// together, the one from before is.
func TestCertificateIsReadAgain(t *testing.T) {
	dir := t.TempDir()
	c := Config{TLSCert: filepath.Join(dir, "tls.crt"), TLSKey: filepath.Join(dir, "tls.key")}
	if _, err := c.TLS(slog.Default()); !errors.Is(err, model.ErrConfig) {
		t.Fatalf("without files: %v; want it to be %q", err, model.ErrConfig)
	}
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cert1, key1 := newPair(t, 1)
	cert2, key2 := newPair(t, 2)
	write(c.TLSCert, cert1)
	write(c.TLSKey, key1)

	var out bytes.Buffer
	f := &certificate{cert: c.TLSCert, key: c.TLSKey, log: slog.New(slog.NewTextHandler(&out, nil)), age: time.Hour}
	if err := f.read(); err != nil {
		t.Fatal(err)
	}
	serial := func() int64 {
		t.Helper()
		pair, err := f.get(nil)
		if err != nil {
			t.Fatal(err)
		}
		return pair.Leaf.SerialNumber.Int64()
	}
	write(c.TLSCert, cert2)
	if n := serial(); n != 1 {
		t.Errorf("before its time, certificate %d is served", n)
	}
	f.age = 0
	for range 3 {
		if n := serial(); n != 1 {
			t.Errorf("with the key of another one, certificate %d is served", n)
		}
	}
	if n := strings.Count(out.String(), "can't be read again"); n != 1 {
		t.Errorf("the log says %d times that the files don't work; want once:\n%s", n, &out)
	}
	write(c.TLSKey, key2)
	if n := serial(); n != 2 {
		t.Errorf("after the renewal, certificate %d is served", n)
	}
	if !strings.Contains(out.String(), "was renewed") {
		t.Errorf("the log doesn't say that the certificate was renewed:\n%s", &out)
	}
	if err := os.Remove(c.TLSCert); err != nil {
		t.Fatal(err)
	}
	if n := serial(); n != 2 {
		t.Errorf("without the file, certificate %d is served", n)
	}
}

// A file that is read while it is written can end in the middle of a certificate that
// signed the first one. Clients may not trust that without the rest.
func TestHalfAChainIsNotServed(t *testing.T) {
	dir := t.TempDir()
	var out bytes.Buffer
	f := &certificate{cert: filepath.Join(dir, "tls.crt"), key: filepath.Join(dir, "tls.key"), log: slog.New(slog.NewTextHandler(&out, nil))}
	leaf, key := newPair(t, 1)
	above, _ := newPair(t, 2)
	chain := slices.Concat(leaf, above)
	serve := func(cert []byte) (int, error) {
		t.Helper()
		if err := errors.Join(os.WriteFile(f.cert, cert, 0o600), os.WriteFile(f.key, key, 0o600)); err != nil {
			t.Fatal(err)
		}
		pair, err := f.get(nil)
		if err != nil || pair == nil {
			return 0, f.read()
		}
		return len(pair.Certificate), nil
	}
	for _, cut := range []int{len(leaf) + 1, len(leaf) + 20, len(leaf) + 100, len(chain) - 10, len(leaf) - 30} {
		if _, err := serve(chain[:cut]); err == nil {
			t.Errorf("at the start, %d of %d bytes are taken", cut, len(chain))
		}
	}
	if n, err := serve(chain); n != 2 {
		t.Fatalf("a chain of %d is served, %v; want 2", n, err)
	}
	for cut := range len(chain) - 1 { // without the last line break it is whole
		if cut == len(leaf) || cut == len(leaf)-1 {
			continue // a whole file that has one certificate
		}
		if n, _ := serve(chain[:cut]); n != 2 {
			t.Fatalf("with %d of %d bytes in the file, a chain of %d is served; want the one from before", cut, len(chain), n)
		}
	}
	if n, err := serve(append([]byte("a comment\n"), append(chain, "\n- another one\n"...)...)); n != 2 || err != nil || strings.Count(out.String(), "was renewed") != 1 {
		t.Errorf("with text around it, a chain of %d is served, %v:\n%s", n, err, &out)
	}
}

// While the files can't be read, because their file system is away, others still get the
// certificate from before.
func TestCertificateOnAFileSystemThatHangs(t *testing.T) {
	dir := t.TempDir()
	f := &certificate{cert: filepath.Join(dir, "tls.crt"), key: filepath.Join(dir, "tls.key"), log: slog.New(slog.DiscardHandler)}
	cert, key := newPair(t, 1)
	if err := errors.Join(os.WriteFile(f.cert, cert, 0o600), os.WriteFile(f.key, key, 0o600), f.read(), os.Remove(f.cert)); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("mkfifo", f.cert).CombinedOutput(); err != nil {
		t.Skipf("no pipe with a name here: %v: %s", err, out)
	}
	stuck := make(chan struct{})
	go func() { defer close(stuck); _, _ = f.get(nil) }() // it waits for somebody who writes
	began := time.Now()
	for reading := false; !reading; {
		f.mu.Lock()
		reading = f.reading
		f.mu.Unlock()
		if time.Since(began) > time.Minute {
			t.Fatal("nobody reads the file")
		}
	}
	got := make(chan bool)
	go func() { pair, err := f.get(nil); got <- err == nil && pair != nil }()
	select {
	case ok := <-got:
		if !ok {
			t.Error("there is no certificate meanwhile")
		}
	case <-time.After(10 * time.Second):
		t.Error("another connection waits for the file")
	}
	w, err := os.OpenFile(f.cert, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	<-stuck
}

// A caller gets a key exchange with ML-KEM if it knows one, P-384 if not, and no
// connection with nothing but the curves that NIST has deprecated.
func TestKeyExchange(t *testing.T) {
	dir := t.TempDir()
	c := Config{TLSCert: filepath.Join(dir, "tls.crt"), TLSKey: filepath.Join(dir, "tls.key")}
	cert, key := newPair(t, 1)
	if err := errors.Join(os.WriteFile(c.TLSCert, cert, 0o600), os.WriteFile(c.TLSKey, key, 0o600)); err != nil {
		t.Fatal(err)
	}
	serves, err := c.TLS(slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		knows   []tls.CurveID
		version uint16
		want    tls.CurveID // 0 is no connection
	}{
		"all that Go knows":         {nil, 0, tls.X25519MLKEM768},
		"a browser":                 {[]tls.CurveID{tls.X25519MLKEM768, tls.X25519, tls.CurveP256, tls.CurveP384}, 0, tls.X25519MLKEM768},
		"before ML-KEM":             {[]tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384}, 0, tls.CurveP384},
		"TLS 1.2":                   {[]tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384}, tls.VersionTLS12, tls.CurveP384},
		"only what NIST deprecated": {[]tls.CurveID{tls.X25519, tls.CurveP256}, 0, 0},
	} {
		// Over TCP, as botcore serves: with a pipe in memory each side waits for the
		// other to read what it writes, and a handshake that asks the caller for
		// another key share then stands still with some versions of Go.
		a, b := tcpPair(t)
		_ = errors.Join(a.SetDeadline(time.Now().Add(10*time.Second)), b.SetDeadline(time.Now().Add(10*time.Second)))
		go func() { _ = tls.Server(b, serves).Handshake(); b.Close() }()
		caller := tls.Client(a, &tls.Config{InsecureSkipVerify: true, CurvePreferences: tc.knows, MaxVersion: tc.version})
		if err := caller.Handshake(); (err == nil) != (tc.want != 0) {
			t.Errorf("%s: %v", name, err)
		} else if got := caller.ConnectionState().CurveID; err == nil && got != tc.want {
			t.Errorf("%s: the keys come from %v; want %v", name, got, tc.want)
		}
		a.Close()
	}
}

// tcpPair is the two ends of a connection on this machine.
func tcpPair(t *testing.T) (caller, server net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	caller, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if server, err = ln.Accept(); err != nil {
		t.Fatal(err)
	}
	return caller, server
}

func newPair(t *testing.T, serial int64) (cert, key []byte) {
	t.Helper()
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	c := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, c, c, private.Public(), private)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
}
