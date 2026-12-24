package command

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestTries(t *testing.T) {
	now := time.Unix(1000, 0)
	tr := newTries()
	tr.now = func() time.Time { return now }
	// use tries until the address has to wait, and returns how often.
	use := func(remote string) (n int) {
		for ; !tr.tooMany(remote) && n < 1000; n++ {
			tr.wrong(remote)
		}
		return n
	}
	if n := use("10.0.0.1:1"); n != triesAtOnce {
		t.Errorf("%d at once; want %d", n, triesAtOnce)
	}
	if n := use("10.0.0.1:2") + use("[::ffff:10.0.0.1]:3"); n != 0 {
		t.Errorf("another port gave %d more", n)
	}
	now = now.Add(2 * time.Second)
	if n := use("10.0.0.1:1"); n != 2*triesPerSecond {
		t.Errorf("%d after two seconds; want %d", n, 2*triesPerSecond)
	}
	now = now.Add(time.Hour)
	if n := use("10.0.0.1:1"); n != triesAtOnce {
		t.Errorf("%d after an hour; want %d", n, triesAtOnce)
	}
	if n := use("10.0.0.2:1"); n != triesAtOnce {
		t.Errorf("%d from another address", n)
	}
	// A host has a whole IPv6 network to itself.
	if n, m := use("[2001:db8::1]:1"), use("[2001:db8::2:3]:1"); n != triesAtOnce || m != 0 {
		t.Errorf("%d and %d from one IPv6 network", n, m)
	}
	if n := use("[2001:db8:0:1::1]:1"); n != triesAtOnce {
		t.Errorf("%d from another IPv6 network", n)
	}
	// However many addresses there are, the memory has an end, and so have the tries.
	for i := range 5 * triesFrom {
		tr.wrong(fmt.Sprintf("10.1.%d.%d:1", i/256, i%256))
	}
	if len(tr.from) > triesFrom+1 {
		t.Errorf("%d addresses are remembered", len(tr.from))
	}
	if n := use("10.200.0.1:1"); n != 0 {
		t.Errorf("%d from one more address", n)
	}
	now = now.Add(time.Hour)
	tr.wrong("10.200.0.1:1")
	if len(tr.from) > 2 {
		t.Errorf("%d addresses are remembered after an hour", len(tr.from))
	}
}

func TestWrongTokensHaveToWait(t *testing.T) {
	r := newAccessRig(t)
	st := &asked{Store: r.st}
	a := NewAccess(st, testToken, slog.New(slog.DiscardHandler))
	now := time.Now()
	a.tries.now = func() time.Time { return now }
	_, known := r.create(NewToken{Kind: "admin"})
	_, unknown := r.create(NewToken{Kind: "admin"})
	try := func(token, from string) *Error {
		_, e := a.Identify(t.Context(), Credentials{Token: token, From: from, Version: ProtocolVersion})
		return e
	}
	if e := try(known, "10.0.0.1:1"); e != nil {
		t.Fatal(e)
	}
	// Calls without a token are no guesses.
	for range 2 * triesAtOnce {
		code(t, "no token", try("", "10.0.0.1:1"), CodeUnauthenticated)
	}
	for i := range triesAtOnce {
		guess := fmt.Sprint("guess ", i)
		if i%2 == 0 {
			_, guess = newToken()
		}
		code(t, "a guess", try(guess, "10.0.0.1:1"), CodeUnauthenticated)
	}
	reads := st.one.Load()
	_, guess := newToken()
	for name, token := range map[string]string{"one more guess": "x", "one in the right form": guess,
		"the right one": testToken, "one that nobody has shown yet": unknown} {
		code(t, name, try(token, "10.0.0.1:2"), CodeUnavailable)
	}
	if n := st.one.Load() - reads; n != 0 {
		t.Errorf("the database was asked %d times for callers that have to wait", n)
	}
	if e := try(known, "10.0.0.1:1"); e != nil {
		t.Errorf("a token that was good before: %v", e)
	}
	if e := try(testToken, "10.0.0.2:1"); e != nil {
		t.Errorf("another address: %v", e)
	}
	now = now.Add(time.Second)
	for _, token := range []string{testToken, unknown} {
		if e := try(token, "10.0.0.1:1"); e != nil {
			t.Errorf("a second later: %v", e)
		}
	}
}

// An id that no token has is looked up once in a while, and a token that is
// created meanwhile works soon.
func TestUnknownTokensAreRemembered(t *testing.T) {
	r := newAccessRig(t)
	st := &asked{Store: r.st}
	a := NewAccess(st, "", slog.New(slog.DiscardHandler))
	now := time.Now()
	a.tries.now = func() time.Time { now = now.Add(time.Second); return now } // nobody has to wait
	id, token := newToken()
	try := func() *Error {
		_, e := a.Identify(t.Context(), Credentials{Token: token, Version: ProtocolVersion})
		return e
	}
	began := time.Now()
	const calls = 500
	for range calls {
		code(t, "an unknown token", try(), CodeUnauthenticated)
	}
	if n, most := st.one.Load(), int64(time.Since(began)/missTTL)+1; n > most {
		t.Errorf("%d reads for %d calls; want at most %d", n, calls, most)
	}
	sum := sha256.Sum256([]byte(token))
	if _, err := r.st.CreateToken(t.Context(), model.Token{ID: id, Kind: model.TokenAdmin, Hash: hex.EncodeToString(sum[:])}); err != nil {
		t.Fatal(err)
	}
	for began := time.Now(); try() != nil; time.Sleep(10 * time.Millisecond) {
		if time.Since(began) > 20*missTTL {
			t.Fatal("the new token doesn't work")
		}
	}
	for i := range 3 * missesOf {
		a.miss(strings.Repeat("x", i%7)+fmt.Sprint(i), time.Now())
	}
	if len(a.missing) > missesOf {
		t.Errorf("%d ids are remembered", len(a.missing))
	}
}

func TestRefusedTokensAreLogged(t *testing.T) {
	r := newAccessRig(t)
	out := &output{}
	a := NewAccess(r.st, testToken, out.log())
	now := time.Now()
	a.refused.now = func() time.Time { return now }
	id, gone := r.create(NewToken{Kind: "admin"})
	if _, e := r.tok.Revoke(t.Context(), Local(), id); e != nil {
		t.Fatal(e)
	}
	unknownID, unknown := newToken()
	const guess = "a guess of somebody"
	round := func() {
		for range 3 {
			for _, token := range []string{gone, unknown, guess, ""} {
				_, e := a.Identify(t.Context(), Credentials{Token: token, From: "10.0.0.1:1", Version: ProtocolVersion})
				code(t, "a bad token", e, CodeUnauthenticated)
			}
		}
	}
	round()
	log := out.String()
	for _, want := range []string{"why=revoked from=10.0.0.1 token=" + id + "\n", "why=unknown from=10.0.0.1 token=" + unknownID + "\n", "why=wrong from=10.0.0.1\n"} {
		if strings.Count(log, want) != 1 {
			t.Errorf("the log has not one line with %q:\n%s", want, log)
		}
	}
	if n := strings.Count(log, "\n"); n != 3 {
		t.Errorf("%d lines; want one for each reason:\n%s", n, log)
	}
	now = now.Add(refusalsEvery)
	round()
	log = out.String()
	if strings.Count(log, "\n") != 6 || strings.Count(log, "more_since_last_line=2") != 3 {
		t.Errorf("after a minute, the log is\n%s", log)
	}
	for _, token := range []string{gone, unknown, guess} {
		if strings.Contains(log, token) {
			t.Error("the log has a token")
		}
	}
	for i := range 3 * refusalsOf {
		a.refused.add(fmt.Sprintf("10.1.%d.%d:1", i/256, i%256), "wrong", "")
	}
	if n := len(a.refused.seen); n > refusalsOf+3 {
		t.Errorf("%d addresses are remembered", n)
	}
}
