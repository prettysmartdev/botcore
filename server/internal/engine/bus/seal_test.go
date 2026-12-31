package bus

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/instkey"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

func keysOf(t *testing.T, b byte) *Keys {
	t.Helper()
	one := func(use byte, n int) []byte { return bytes.Repeat([]byte{b, use}, n/2) }
	k, err := NewKeys(instkey.Bus{Seal: one(1, 32), Labels: one(2, 32), Join: one(3, 32), Name: one(4, 8)})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// What one instance seals, another of the installation opens, and nobody else:
// not with another key, not as the other kind, not changed and not cut short.
func TestSeal(t *testing.T) {
	ours, same, theirs := keysOf(t, 1), keysOf(t, 1), keysOf(t, 2)
	plain := []byte("thread 4711 of acme says hello")
	msg := ours.sealed(sealedText, plain)
	if got, err := same.open(sealedText, msg); err != nil || !bytes.Equal(got, plain) {
		t.Fatalf("another instance opens %q, %v", got, err)
	}
	if bytes.Contains(msg, []byte("acme")) || bytes.Contains(msg, []byte("hello")) {
		t.Error("the sealed message shows what is in it")
	}
	if again := ours.sealed(sealedText, plain); bytes.Equal(again, msg) {
		t.Error("the same message is sealed the same twice")
	}
	if _, err := theirs.open(sealedText, msg); !errors.Is(err, errStranger) {
		t.Errorf("another installation opens it: %v", err)
	}
	if _, err := same.open(sealedWake, msg); !errors.Is(err, errStranger) {
		t.Errorf("it opens as a wake-up: %v", err)
	}
	for i := range msg {
		changed := bytes.Clone(msg)
		changed[i] ^= 0x80
		if _, err := same.open(sealedText, changed); err == nil {
			t.Fatalf("it opens with byte %d changed", i)
		}
	}
	for n := range len(msg) {
		if _, err := same.open(sealedText, msg[:n]); !errors.Is(err, errStranger) {
			t.Fatalf("the first %d bytes open: %v", n, err)
		}
	}
	if _, err := NewKeys(instkey.Bus{Seal: []byte("short")}); err == nil {
		t.Error("keys that the key of the installation didn't make are taken")
	}
	if _, err := NewKeys(instkey.New().Bus()); err != nil {
		t.Error(err)
	}
}

// The keys of an installation are the same at each of its instances, differ from
// each other, and say nothing of the key that they come from.
func TestKeys(t *testing.T) {
	a, b, other := keysOf(t, 1), keysOf(t, 1), keysOf(t, 2)
	if a.Join != b.Join || a.Join == other.Join || a.Join.Name == "" || len(a.Join.Secret) < 32 {
		t.Errorf("how instances join: %+v, %+v, %+v", a.Join, b.Join, other.Join)
	}
	if strings.ContainsAny(a.Join.Name+a.Join.Secret, " .*>\t\n") {
		t.Errorf("NATS can't take the name %q or the secret", a.Join.Name)
	}
	acme := a.Label(OfTenant, "acme")
	if acme != b.Label(OfTenant, "acme") || acme == other.Label(OfTenant, "acme") || acme == a.Label(OfRoot, "acme") || acme == a.Label(OfTenant, "acme2") {
		t.Error("the labels are not one for each name, kind and installation")
	}
	if strings.Contains(acme.String(), "acme") || len(acme.String()) != 32 {
		t.Errorf("the label is %q", acme)
	}
}

// What is written is what is read, and what is not a message is refused and
// never panics.
func TestWire(t *testing.T) {
	from := strings.Repeat("s", senderLen)
	for _, tenants := range [][]string{nil, {"acme"}, {"acme", "other", ""}} {
		got, k, names, ok := decodeWake(encodeWake(from, Stored|Work, tenants))
		if !ok || got != from || k != Stored|Work || len(names) != len(tenants) || len(tenants) > 0 && !reflect.DeepEqual(names, tenants) {
			t.Errorf("a wake-up for %q is read as %q, %v, %q, %v", tenants, got, k, names, ok)
		}
	}
	text := Text{EarlyText: model.EarlyText{Thread: "th", Turn: "tu", Step: "k", Attempt: 3, Offset: 1 << 40, Text: "héllo\x00"},
		Scope: model.Scope{"acme", "team"}, Root: "root", Seen: store.Seen{Generation: 1<<62 + 5, Deletes: 9}}
	msg := encodeText(from, text)
	got, back, ok := decodeText(msg)
	if !ok || got != from || !reflect.DeepEqual(back, text) {
		t.Errorf("text is read as %+v, %v", back, ok)
	}
	for n := range len(msg) {
		if _, _, ok := decodeText(msg[:n]); ok && n < len(msg)-len(text.Text) {
			t.Fatalf("the first %d bytes are read as text", n)
		}
		_, _, _, _ = decodeWake(msg[:n])
	}
	// More at the end is from a newer version, and is left alone.
	if _, back, ok := decodeText(append(msg, 1, 2, 3)); !ok || !reflect.DeepEqual(back, text) {
		t.Errorf("text with more at its end is read as %+v, %v", back, ok)
	}
}
