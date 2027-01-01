package instkey

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fixed is the key 00 01 02 … 1f, for the vectors.
func fixed() Key {
	var k [Size]byte
	for i := range k {
		k[i] = byte(i)
	}
	return keyOf(k)
}

const fixedText = "bck_1_AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQTCQKRMFYYDENBWHA5DYPQ_U2ZDTTSR"

func TestText(t *testing.T) {
	if got := fixed().Reveal(); got != fixedText {
		t.Fatalf("the text of the fixed key is %s", got)
	}
	k, err := Parse(fixedText + "\n")
	if err != nil || !k.Equal(fixed()) {
		t.Fatalf("Parse: %v", err)
	}
	a, b := New(), New()
	if a.Equal(b) {
		t.Fatal("two new keys are the same")
	}
	back, err := Parse(a.Reveal())
	if err != nil || !back.Equal(a) {
		t.Fatalf("a new key doesn't come back from its text: %v", err)
	}
}

// Each wrong form is refused with its own message, and no message has the text in it.
func TestWrongForms(t *testing.T) {
	other := []byte(fixedText)
	other[20] = 'B' // was another letter
	for _, c := range []struct {
		name, text string
		want       error
	}{
		{"empty", "", ErrEmpty},
		{"only space", " \n", ErrEmpty},
		{"cut off", fixedText[:40], ErrCutOff},
		{"cut off in the checksum", fixedText[:len(fixedText)-1], ErrCutOff},
		{"too long", fixedText + "A", ErrCutOff},
		{"only the prefix", "bck_1", ErrCutOff},
		{"one wrong character", string(other), ErrCharacter},
		{"a character that no key has", strings.Replace(fixedText, "AAAQ", "AA1Q", 1), ErrCharacter},
		{"lower case", "bck_1_" + strings.ToLower(fixedText[6:]), ErrCharacter},
		{"another version", strings.Replace(fixedText, "bck_1_", "bck_2_", 1), ErrVersion},
		{"a password", "correct horse battery staple", ErrForm},
		{"a token", "bct_abcdefghijkl_ABCDEFGHIJKLMNOPQRSTUVWXYZ", ErrForm},
		{"32 bytes in hex", strings.Repeat("ab", 32), ErrForm},
	} {
		k, err := Parse(c.text)
		if !errors.Is(err, c.want) || !k.IsZero() {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
		if err != nil && len(c.text) > 8 && strings.Contains(err.Error(), c.text[6:]) {
			t.Errorf("%s: the message has the text in it: %v", c.name, err)
		}
	}
	seen := map[string]bool{}
	for _, err := range []error{ErrEmpty, ErrForm, ErrVersion, ErrCutOff, ErrCharacter, ErrMissing} {
		if seen[err.Error()] {
			t.Errorf("two errors say the same: %v", err)
		}
		seen[err.Error()] = true
	}
}

func TestFromSettings(t *testing.T) {
	dir := t.TempDir()
	write := func(name, text string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	good, empty, cut := write("good", fixedText+"\n"), write("empty", ""), write("cut", fixedText[:30])
	if k, err := FromSettings("", good); err != nil || !k.Equal(fixed()) {
		t.Fatalf("from a file: %v", err)
	}
	if k, err := FromSettings(fixedText, ""); err != nil || !k.Equal(fixed()) {
		t.Fatalf("from the text: %v", err)
	}
	for _, c := range []struct {
		name, text, file, want string
	}{
		{"both", fixedText, good, "both set"},
		{"neither", "", "", "has no installation key"},
		{"an empty file", "", empty, "is empty"},
		{"a file that isn't there", "", filepath.Join(dir, "none"), "read the file"},
		{"a file that is cut off", "", cut, "not whole"},
		{"a password", "hunter2hunter2hunter2", "", "not an installation key"},
		{"the key in the place of the file", "", fixedText, "not the name of a file"},
	} {
		_, err := FromSettings(c.text, c.file)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want an error with %q", c.name, err, c.want)
		}
		if err != nil && strings.Contains(err.Error(), "AAAQEAYE") {
			t.Errorf("%s: the message has the key in it: %v", c.name, err)
		}
	}
}

// A key that somebody else has made, as for a container, names the user who can't read it.
func TestFileOfAnotherUser(t *testing.T) {
	if os.Geteuid() <= 0 {
		t.Skip("root can read every file, and Windows has no such users")
	}
	p := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(p, []byte(fixedText), 0o200); err != nil {
		t.Fatal(err)
	}
	if _, err := FromSettings("", p); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("the user %d here", os.Geteuid())) {
		t.Errorf("got %v", err)
	}
}

// However a key is printed, it isn't there.
func TestNeverPrinted(t *testing.T) {
	k := fixed()
	secret := k.Reveal()[6:20]
	j, _ := json.Marshal(struct{ K Key }{k})
	for _, out := range []string{fmt.Sprint(k), fmt.Sprintf("%v %+v %#v %s %q %x %d", k, k, k, k, k, k, k), fmt.Sprintf("%v", &k),
		fmt.Sprintf("%+v", struct{ K Key }{k}), string(j)} {
		if strings.Contains(out, secret) || strings.Contains(out, "0 1 2 3") || strings.Contains(out, "000102") {
			t.Errorf("a printed key shows: %s", out)
		}
		if !strings.Contains(out, "installation key") {
			t.Errorf("no placeholder in %q", out)
		}
	}
}

// Nor is it there when somebody prints a struct with a key in a field that isn't exported,
// where fmt calls no method.
func TestNeverPrintedFromInside(t *testing.T) {
	type config struct{ key Key }
	c := config{fixed()}
	for _, out := range []string{fmt.Sprintf("%v %+v %#v", c, c, c), fmt.Sprintf("%+v", &c)} {
		if strings.Contains(out, "0 1 2 3") || strings.Contains(out, "0x0, 0x1, 0x2") {
			t.Errorf("a printed key shows: %s", out)
		}
	}
}

func TestHide(t *testing.T) {
	key := fixed().Reveal()
	for text, want := range map[string]string{
		`unexpected argument "` + key + `"`: `unexpected argument "[installation key]"`,
		key[:30] + " " + key + "x":          "[installation key] [installation key]",
		"bck_ and nothing else":             "bck_ and nothing else",
	} {
		if got := Hide(text); got != want {
			t.Errorf("Hide made %q; want %q", got, want)
		}
	}
}

// The first bytes of every derived key, for the fixed key. Whoever changes how a key is
// made changes every identifier, every page token and what instances of two versions
// say to each other, so this must fail then.
func TestVectors(t *testing.T) {
	k := fixed()
	bus := k.Bus()
	for _, v := range []struct {
		name string
		got  []byte
		want string
	}{
		{"check", k.Check(), "c18d1134c313bfb87ca36d54038dcf41"},
		{"pages", k.Pages(), "def1120d86462f5d367225e86083f2bc"},
		{"ids", k.IDs(), "dcd2234230b90b0ee7c67bad6883808a"},
		{"seal", bus.Seal, "6c0e588f0d8eb5c78781541c4a17512a"},
		{"labels", bus.Labels, "2607efb6e4855f2e248d57d377f8c8be"},
		{"join", bus.Join, "80c3e5f8d93f2bd93def319a12cb2dbd"},
		{"name", bus.Name, "dfa33e05c5c8200c"},
		{"authority", k.derive(forAuthority, 32), "9561fd87acd388b8497629390935fe84"},
	} {
		n := min(16, len(v.got))
		if got := hex.EncodeToString(v.got[:n]); got != v.want {
			t.Errorf("%s: %s, want %s", v.name, got, v.want)
		}
	}
	// No two are the same, and none is the key.
	all := [][]byte{k.bytes(), k.Check(), k.Pages(), k.IDs(), bus.Seal, bus.Labels, bus.Join, k.derive(forAuthority, 32)}
	for i := range all {
		for j := range all[:i] {
			if bytes.Equal(all[i], all[j]) {
				t.Errorf("the keys %d and %d are the same", i, j)
			}
		}
	}
	if bytes.Equal(New().Check(), k.Check()) {
		t.Error("another key has the same check value")
	}
}

func TestAuthority(t *testing.T) {
	k := fixed()
	_, a, err := k.authority()
	if err != nil {
		t.Fatal(err)
	}
	_, b, _ := k.authority()
	if !bytes.Equal(a.RawSubjectPublicKeyInfo, b.RawSubjectPublicKeyInfo) || !bytes.Equal(a.RawSubject, b.RawSubject) {
		t.Error("the authority is not the same each time")
	}
	one, _ := k.BusTLS(nil)
	two, _ := k.BusTLS(nil)
	if bytes.Equal(one.Certificates[0].Certificate[0], two.Certificates[0].Certificate[0]) {
		t.Error("two starts have the same certificate")
	}
	if one.MinVersion != tls.VersionTLS13 || one.ClientAuth < tls.RequireAnyClientCert || one.VerifyConnection == nil {
		t.Errorf("the configuration lets more in than it should: %x %v", one.MinVersion, one.ClientAuth)
	}
}

// handshake connects two configurations over a pipe, the first as the side that dials.
func handshake(t *testing.T, dials, accepts *tls.Config) (dialErr, acceptErr error) {
	t.Helper()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	_ = a.SetDeadline(time.Now().Add(5 * time.Second))
	_ = b.SetDeadline(time.Now().Add(5 * time.Second))
	done := make(chan error, 1)
	go func() {
		srv := tls.Server(b, accepts)
		err := srv.Handshake()
		if err == nil {
			_, err = srv.Write([]byte("x")) // a client learns of a refused certificate with the first read
		}
		done <- err
	}()
	client := tls.Client(a, dials)
	dialErr = client.Handshake()
	if dialErr == nil {
		_, dialErr = client.Read(make([]byte, 1))
	}
	_ = a.Close()
	return dialErr, <-done
}

// Instances of one installation take each other, in both directions, whatever name the
// one that dials asks for, and nobody else: not without a certificate, not with one of
// another installation or of an authority that the system trusts, and not over TLS 1.2.
func TestBusTLS(t *testing.T) {
	k, other := fixed(), New()
	mine := func() *tls.Config {
		c, err := k.BusTLS(nil)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	theirs, _ := other.BusTLS(nil)
	for _, name := range []string{"", "10.0.0.7", "bus.example", BusServerName} {
		dials := mine()
		dials.ServerName = name
		if d, a := handshake(t, dials, mine()); d != nil || a != nil {
			t.Errorf("two instances don't connect when %q is asked for: %v, %v", name, d, a)
		}
	}
	bare := mine()
	bare.Certificates = nil
	old := mine()
	old.MinVersion, old.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
	plain := &tls.Config{InsecureSkipVerify: true}
	for name, c := range map[string]struct{ dials, accepts *tls.Config }{
		"another installation dials":   {theirs, mine()},
		"another installation accepts": {mine(), theirs},
		"no certificate":               {bare, mine()},
		"TLS 1.2 dials":                {old, mine()},
		"TLS 1.2 accepts":              {mine(), old},
		"any TLS client":               {plain, mine()},
	} {
		if d, a := handshake(t, c.dials, c.accepts); d == nil && a == nil {
			t.Errorf("%s: the connection was made", name)
		}
	}
}

// The bus uses nothing that NIST has deprecated: an instance signs with ML-DSA-65, its
// certificate is signed with the same, and the key exchange has ML-KEM in it, also if the
// other side would rather do without.
func TestBusAlgorithms(t *testing.T) {
	c, err := fixed().BusTLS(nil)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(c.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if cert.SignatureAlgorithm != x509.MLDSA65 || cert.PublicKeyAlgorithm != x509.MLDSA {
		t.Errorf("a certificate for %v, signed with %v", cert.PublicKeyAlgorithm, cert.SignatureAlgorithm)
	}
	a, b := net.Pipe()
	go func() { _ = tls.Server(b, c.Clone()).Handshake() }()
	dials := tls.Client(a, c.Clone())
	if err := dials.Handshake(); err != nil {
		t.Fatal(err)
	}
	if got := dials.ConnectionState().CurveID; got != tls.X25519MLKEM768 {
		t.Errorf("the keys come from %v", got)
	}
	_, _ = a.Close(), b.Close()
	old := c.Clone()
	old.CurvePreferences = []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384}
	if d, _ := handshake(t, old, c); d == nil {
		t.Error("an instance without ML-KEM is taken")
	}
}

// Two instances whose clocks are 12 hours apart connect, whichever is ahead, because a
// certificate is valid from a day before the clock of the instance that made it.
func TestBusTLSWithOtherClocks(t *testing.T) {
	k := fixed()
	at := func(off time.Duration) *tls.Config {
		c, err := k.BusTLS(func() time.Time { return time.Now().Add(off) })
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	for _, off := range []time.Duration{12 * time.Hour, -12 * time.Hour, 23 * time.Hour} {
		if d, a := handshake(t, at(0), at(off)); d != nil || a != nil {
			t.Errorf("an instance whose clock is %v off is not taken, or doesn't take: %v, %v", off, d, a)
		}
		if d, a := handshake(t, at(off), at(0)); d != nil || a != nil {
			t.Errorf("an instance whose clock is %v off doesn't connect: %v, %v", off, d, a)
		}
	}
	// Two days are more than anything keeps apart.
	if d, a := handshake(t, at(0), at(-49*time.Hour)); d == nil && a == nil {
		t.Error("a clock that is two days behind is taken")
	}
}
