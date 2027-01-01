package instkey

import (
	"bytes"
	"crypto/sha3"
	"encoding/hex"
	"testing"
)

// The examples of c2sp.org/XAES-256-GCM, and its sum over 10,000 random ones.
func TestAEAD(t *testing.T) {
	nonce, plain := []byte("ABCDEFGHIJKLMNOPQRSTUVWX"), []byte("XAES-256-GCM")
	for _, c := range []struct {
		key    byte
		extra  string
		sealed string
	}{
		{1, "", "ce546ef63c9cc60765923609b33a9a1974e96e52daf2fcf7075e2271"},
		{3, "c2sp.org/XAES-256-GCM", "986ec1832593df5443a179437fd083bf3fdb41abd740a21f71eb769d"},
	} {
		a, err := NewAEAD(bytes.Repeat([]byte{c.key}, 32))
		if err != nil {
			t.Fatal(err)
		}
		sealed := a.Seal(nil, nonce, plain, []byte(c.extra))
		if got := hex.EncodeToString(sealed); got != c.sealed {
			t.Errorf("sealed as %s; want %s", got, c.sealed)
		}
		if got, err := a.Open(nil, nonce, sealed, []byte(c.extra)); err != nil || !bytes.Equal(got, plain) {
			t.Errorf("opened as %q, %v", got, err)
		}
		if _, err := a.Open(nil, nonce, sealed, []byte("other")); err == nil {
			t.Error("it opens with something else beside it")
		}
	}

	from, sum := sha3.NewSHAKE128(), sha3.NewSHAKE128()
	read := func(n int) []byte { b := make([]byte, n); _, _ = from.Read(b); return b }
	upTo255 := func() []byte { return read(int(read(1)[0])) }
	for range 10_000 {
		a, err := NewAEAD(read(32))
		if err != nil {
			t.Fatal(err)
		}
		nonce := read(24)
		plain := upTo255()
		extra := upTo255()
		sealed := a.Seal(nil, nonce, plain, extra)
		if got, err := a.Open(nil, nonce, sealed, extra); err != nil || !bytes.Equal(got, plain) {
			t.Fatalf("opened as %x, %v; want %x", got, err, plain)
		}
		_, _ = sum.Write(sealed)
	}
	got := make([]byte, 32)
	_, _ = sum.Read(got)
	if hex.EncodeToString(got) != "e6b9edf2df6cec60c8cbd864e2211b597fb69a529160cd040d56c0c210081939" {
		t.Errorf("the sum over all is %x", got)
	}
	if _, err := NewAEAD(make([]byte, 16)); err == nil {
		t.Error("a key for AES-128 is taken")
	}
}
