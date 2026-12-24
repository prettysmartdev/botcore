package acp

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// NewBench gives the tests outside this package a thread without a botcore.
// approve answers its questions.
func NewBench(approve func(json.RawMessage) (json.RawMessage, error)) *fakeThread {
	f := newFakeThread()
	f.answer = func(q runtime.Question) (runtime.Answer, error) {
		data, err := approve(q.Data)
		return runtime.Answer{Data: data}, err
	}
	return f
}

func AgentPath() string { return testAgent }

// Probe finds out how far an agent gets without a turn, and logs every answer.
// It is for an agent that has no login.
func Probe(t *testing.T, cfg Config, dir string) {
	cfg.StartTimeout = 2 * time.Minute
	cfg.Logger = slog.New(slog.NewTextHandler(t.Output(), nil))
	place := Place{Dir: dir}
	a, err := launch(t.Context(), cfg, place, cfg.Logger)
	if err != nil {
		t.Logf("initialize failed: %v", err)
		return
	}
	defer func() {
		start := time.Now()
		a.close()
		t.Logf("closing took %s, and the agent ended with: %s", time.Since(start).Round(time.Millisecond), a.proc.state())
	}()
	hello, _ := json.MarshalIndent(a.hello, "", "  ")
	t.Logf("initialize answered %s", hello)

	id, err := a.newSession(t.Context(), cfg.StartTimeout, dir)
	t.Logf("session/new gave %q, error: %v", id, err)
	if err == nil {
		in := a.prompt([]string{"Say hello."})
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		defer context.AfterFunc(ctx, a.proc.kill)()
		for done := false; !done; {
			it, ok := in.peek()
			if !ok {
				<-in.arrived
				continue
			}
			in.drop()
			refuse(it)
			switch it.kind {
			case itemDone:
				done = true
				t.Logf("session/prompt stopped with %+v, error: %v", it.stop, it.err)
			case itemText:
				t.Logf("message: %q", it.text)
			default:
				data, _ := json.Marshal(it.data)
				t.Logf("event %s: %.500s", it.event, data)
			}
		}
	}
	for _, path := range []string{PathResume, PathLoad} {
		if !a.can(path) {
			continue
		}
		for name, id := range map[string]string{"the session above": id, "one that isn't there": "00000000-0000-4000-8000-000000000000"} {
			if id == "" {
				continue
			}
			b, err := launch(t.Context(), cfg, place, cfg.Logger)
			if err != nil {
				t.Logf("starting it again failed: %v", err)
				continue
			}
			n, err := b.reopen(t.Context(), cfg.StartTimeout, path, id, dir)
			t.Logf("%s of %s replayed %d messages, error: %v", path, name, n, err)
			b.close()
		}
	}
}
