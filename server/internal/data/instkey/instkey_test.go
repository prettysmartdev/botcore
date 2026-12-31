package instkey

import (
	"bytes"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fixed is the key 00 01 02 … 1f, for the vectors.
func fixed() Key {
	k := Key{ok: true}
	for i := range k.k {
		k.k[i] = byte(i)
	}
	return k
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
		{"authority", k.derive(forAuthority, 32), "87877165f36e5ce67073fc68a1fcbdf7"},
	} {
		n := min(16, len(v.got))
		if got := hex.EncodeToString(v.got[:n]); got != v.want {
			t.Errorf("%s: %s, want %s", v.name, got, v.want)
		}
	}
	// No two are the same, and none is the key.
	all := [][]byte{k.k[:], k.Check(), k.Pages(), k.IDs(), bus.Seal, bus.Labels, bus.Join, k.derive(forAuthority, 32)}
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
	if !bytes.Equal(a.Raw, b.Raw) {
		t.Error("the certificate of the authority is not the same each time")
	}
	_, other, _ := New().authority()
	now := time.Now()
	// Two instances whose clocks are 12 hours apart, in both directions.
	for _, apart := range []time.Duration{0, 12 * time.Hour, -12 * time.Hour} {
		cfg, err := k.BusTLS(now.Add(apart))
		if err != nil {
			t.Fatal(err)
		}
		leaf, err := x509.ParseCertificate(cfg.Certificates[0].Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		for _, use := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
			pool := x509.NewCertPool()
			pool.AddCert(a)
			if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, CurrentTime: now, DNSName: BusServerName, KeyUsages: []x509.ExtKeyUsage{use}}); err != nil {
				t.Errorf("clocks %v apart: %v", apart, err)
			}
			pool = x509.NewCertPool()
			pool.AddCert(other)
			if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, CurrentTime: now, DNSName: BusServerName, KeyUsages: []x509.ExtKeyUsage{use}}); err == nil {
				t.Error("the authority of another installation accepts the certificate")
			}
		}
		if cfg.MinVersion != 0x0304 || cfg.ClientAuth.String() != "RequireAndVerifyClientCert" {
			t.Errorf("TLS config: %x %v", cfg.MinVersion, cfg.ClientAuth)
		}
	}
	one, _ := k.BusTLS(now)
	two, _ := k.BusTLS(now)
	if bytes.Equal(one.Certificates[0].Certificate[0], two.Certificates[0].Certificate[0]) {
		t.Error("two starts have the same certificate")
	}
}
