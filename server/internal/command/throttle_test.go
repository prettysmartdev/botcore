package command

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

func TestTries(t *testing.T) {
	now := time.Unix(1000, 0)
	tr := newTries()
	tr.now = func() time.Time { return now }
	// use tries until an answer is held back, and returns how many were not.
	use := func(remote string) (n int) {
		for !tr.wrong(remote) && n < 1000 {
			n++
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

// Everyone behind a proxy has one address. A flood of wrong tokens from there
// holds back its own answers, and no right token, also not one that the instance
// has never seen, as after a failover.
func TestWrongTokensDontKeepOutRightOnes(t *testing.T) {
	r := newAccessRig(t)
	a := NewAccess(r.st, testToken, slog.New(slog.DiscardHandler))
	a.holdBack = time.Hour
	now := time.Now()
	a.tries.now = func() time.Time { return now }
	const proxy = "10.0.0.1:1"
	try := func(ctx context.Context, token, from string) *Error {
		_, e := a.Identify(ctx, Credentials{Token: token, From: from, Version: ProtocolVersion})
		return e
	}
	// Calls without a token are not counted.
	for range 2 * triesAtOnce {
		code(t, "no token", try(t.Context(), "", proxy), CodeUnauthenticated)
	}
	guess := func(i int) string {
		if i%2 == 0 {
			_, token := newToken()
			return token
		}
		return fmt.Sprint("guess ", i)
	}
	for i := range triesAtOnce {
		code(t, "a guess", try(t.Context(), guess(i), proxy), CodeUnauthenticated)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	held := make(chan *Error, 50)
	for i := range cap(held) {
		go func() { held <- try(ctx, guess(i), proxy) }()
	}
	// Each of these would hang for an hour if it were held back.
	for range 3 {
		_, unseen := r.create(NewToken{Kind: "admin"})
		for name, token := range map[string]string{"the static token": testToken, "a token that was never seen": unseen} {
			if e := try(t.Context(), token, proxy); e != nil {
				t.Errorf("%s: %v", name, e)
			}
		}
	}
	code(t, "a guess from another address", try(t.Context(), "x", "10.0.0.2:1"), CodeUnauthenticated)
	select {
	case e := <-held:
		t.Fatalf("one guess too many was answered at once: %v", e)
	default:
	}
	cancel()
	for range cap(held) {
		<-held
	}
	now = now.Add(time.Second)
	code(t, "a guess a second later", try(t.Context(), "x", proxy), CodeUnauthenticated)
}

// slow is a store that answers about unknown tokens only when it is told to.
type slow struct {
	store.Store
	unknown   map[string]bool // the ids to be slow with
	answer    chan struct{}
	now, most atomic.Int64
}

func (s *slow) Token(ctx context.Context, id string) (model.Token, error) {
	if s.unknown[id] {
		n := s.now.Add(1)
		defer s.now.Add(-1)
		for m := s.most.Load(); n > m && !s.most.CompareAndSwap(m, n); m = s.most.Load() {
		}
		select {
		case <-s.answer:
		case <-ctx.Done():
			return model.Token{}, ctx.Err()
		}
	}
	return s.Store.Token(ctx, id)
}

// Made-up ids take only a few reads at once. Tokens that are known go past them,
// and one that isn't waits for its turn and gets in.
func TestReadsOfUnknownTokensAreBounded(t *testing.T) {
	r := newAccessRig(t)
	st := &slow{Store: r.st, unknown: map[string]bool{}, answer: make(chan struct{})}
	a := NewAccess(st, testToken, slog.New(slog.DiscardHandler))
	a.holdBack = 0
	a.ttl = 0 // a known token is read again each time
	_, known := r.create(NewToken{Kind: "admin"})
	_, unseen := r.create(NewToken{Kind: "admin"})
	try := func(token string) *Error {
		_, e := a.Identify(t.Context(), Credentials{Token: token, From: "10.0.0.1:1", Version: ProtocolVersion})
		return e
	}
	if e := try(known); e != nil {
		t.Fatal(e)
	}
	made := make([]string, 5*looksAtOnce)
	for i := range made {
		var id string
		id, made[i] = newToken()
		st.unknown[id] = true
	}
	wrong := make(chan *Error, len(made))
	for _, token := range made {
		go func() { wrong <- try(token) }()
	}
	for began := time.Now(); st.now.Load() < looksAtOnce; time.Sleep(time.Millisecond) {
		if time.Since(began) > 30*time.Second {
			t.Fatalf("only %d reads go on", st.now.Load())
		}
	}
	for name, token := range map[string]string{"the static token": testToken, "a known token": known} {
		if e := try(token); e != nil {
			t.Errorf("%s: %v", name, e)
		}
	}
	right := make(chan *Error, 1)
	go func() { right <- try(unseen) }()
	close(st.answer)
	if e := <-right; e != nil {
		t.Errorf("a token that was not seen before: %v", e)
	}
	for range made {
		code(t, "a made-up token", <-wrong, CodeUnauthenticated)
	}
	if n := st.most.Load(); n != looksAtOnce {
		t.Errorf("%d reads at once; want %d", n, looksAtOnce)
	}
}

// An id that no token has is looked up once in a while, and a token that is
// created meanwhile works soon.
func TestUnknownTokensAreRemembered(t *testing.T) {
	r := newAccessRig(t)
	st := &asked{Store: r.st}
	a := NewAccess(st, "", slog.New(slog.DiscardHandler))
	a.holdBack = 0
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
