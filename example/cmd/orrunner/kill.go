package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path"
	"sync"
	"syscall"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/openresponses"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// points names every moment at which this process can die: before a call to
// botcore is sent, and after botcore has answered it but before the runner has
// seen the answer. All work of a turn lies between two such calls, so these are
// all its boundaries. A name looks like
//
//	before CommitStep model/0 (turn 1, #2)
//
// for the second time this process stores that step in the first turn it runs. A
// turn that parks runs twice. Accepting a turn is "AcceptTurn (#2)", for the
// second one that this process accepts. The first ask for a next turn is
// "NextTurn" without more: a wake-up that comes late can make the runner ask once
// in vain.
type points struct {
	log    *slog.Logger
	killAt string
	trace  *os.File

	mu    sync.Mutex
	turns map[core.TurnID]int
	turn  int
	key   string // the step under way
	seen  map[string]int
}

func newPoints(log *slog.Logger, killAt, trace string) (*points, error) {
	p := &points{log: log, killAt: killAt, turns: map[core.TurnID]int{}, seen: map[string]int{}}
	if trace != "" {
		f, err := os.OpenFile(trace, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return nil, err
		}
		p.trace = f
	}
	return p, nil
}

func (p *points) begin(id core.TurnID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.turns[id] == 0 {
		p.turns[id] = len(p.turns) + 1
	}
	p.turn, p.key = p.turns[id], ""
}

func (p *points) step(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.key = key
}

// at is called at a point, and doesn't return if it is the one to die at.
func (p *points) at(when, method string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	name := when + " " + method
	if method != "NextTurn" && method != "AcceptTurn" {
		if p.key != "" {
			name += " " + p.key
		}
		name = fmt.Sprintf("%s (turn %d", name, p.turn)
	}
	p.seen[name]++
	switch n := p.seen[name]; {
	case method == "AcceptTurn":
		name = fmt.Sprintf("%s (#%d)", name, n)
	case method != "NextTurn":
		name = fmt.Sprintf("%s, #%d)", name, n)
	case n > 1:
		return
	}
	if p.trace != nil {
		fmt.Fprintln(p.trace, name)
	}
	if name == p.killAt {
		p.log.Warn("dying on purpose", "at", name)
		// Die the way a killed process does: no cleanup, nothing sent.
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	}
}

// transport is what the runner's calls to botcore go through.
type transport struct {
	next http.RoundTripper
	p    *points
}

func (t transport) RoundTrip(req *http.Request) (*http.Response, error) {
	method := path.Base(req.URL.Path)
	switch method {
	case "AcceptTurn", "BeginStep", "StreamText", "CommitStep", "EndTurn", "NextTurn":
	default:
		return t.next.RoundTrip(req)
	}
	if method == "StreamText" {
		all, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
		req = req.Clone(req.Context())
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(all)), nil }
		req.Body, _ = req.GetBody()
		if early(all) {
			return t.next.RoundTrip(req)
		}
	}
	t.p.at("before", method)
	res, err := t.next.RoundTrip(req)
	if err == nil {
		// Botcore answers a call after its transaction.
		t.p.at("after", method)
	}
	return res, err
}

// early reports whether a StreamText carries text for live readers only. When
// those are sent depends on time, and nothing depends on whether they arrive.
// The mark is the last field of the message, number 6, and true.
func early(message []byte) bool { return bytes.HasSuffix(message, []byte{6 << 3, 1}) }

// watched is the agent, with a note of which step is under way. It changes
// nothing about the runtime.
type watched struct {
	*openresponses.Runtime
	p *points
}

func (w watched) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	s, err := w.Runtime.Open(ctx, th)
	if err != nil {
		return nil, err
	}
	return watchedSession{s, w.p}, nil
}

type watchedSession struct {
	runtime.Session
	p *points
}

func (s watchedSession) RunTurn(ctx context.Context, t runtime.Turn) error {
	s.p.begin(t.ID())
	defer s.p.step("")
	return s.Session.RunTurn(ctx, watchedTurn{t, s.p})
}

type watchedTurn struct {
	runtime.Turn
	p *points
}

func (t watchedTurn) Step(ctx context.Context, key string, e runtime.Effect, fn runtime.StepFunc) (json.RawMessage, error) {
	t.p.step(key)
	return t.Turn.Step(ctx, key, e, fn)
}

func (t watchedTurn) Ask(ctx context.Context, key string, q runtime.Question) (runtime.Answer, error) {
	t.p.step(key)
	return t.Turn.Ask(ctx, key, q)
}

func (t watchedTurn) Steer(ctx context.Context, key string) ([]core.Message, error) {
	t.p.step(key)
	return t.Turn.Steer(ctx, key)
}
