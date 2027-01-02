package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// session is the instance of one thread. Its agent process can be replaced: one
// that died is started again by the next turn.
type session struct {
	rt     *Runtime
	thread runtime.Thread // Refs are kept up to date
	place  Place
	log    *slog.Logger

	agent *agent // nil before the start and after Pause and Close
	id    string // the agent's session, or empty if it needs a new one

	// What the first prompt to this process has to make up for.
	path   string // the way the agent got its memory; empty once that is stored
	tried  []string
	seed   bool  // the session is empty
	behind int64 // if not 0, the session knows the log only up to here
}

// connect starts the agent and restores its session if there is one. It leaves
// id empty if the thread needs a new session.
func (s *session) connect(ctx context.Context) error {
	s.stopAgent()
	s.id, s.path, s.tried, s.seed = "", "", nil, true
	cfg := s.rt.cfg
	a, err := launch(ctx, cfg, s.place, s.log)
	if err != nil {
		return err
	}
	old := s.thread.Refs[RefSession].Value
	for _, path := range []string{PathResume, PathLoad} {
		if old == "" || !a.can(path) {
			continue
		}
		if path == PathResume && s.thread.Refs[RefPrompted].Value != old {
			s.tried = append(s.tried, "resume: no prompt has ended in this session yet")
			continue
		}
		replayed, err := a.reopen(ctx, cfg.StartTimeout, path, old, s.place.Dir)
		if err == nil {
			s.id, s.path = old, path
			s.seed = path == PathLoad && replayed == 0
			if s.seed {
				s.tried = append(s.tried, "load: the agent's session is empty")
			}
			break
		}
		if ctx.Err() != nil {
			a.close()
			return context.Cause(ctx)
		}
		// The session is there, and only its mode isn't the one of the Config. It
		// stays the thread's session: the turn fails, and the next one opens it
		// again. Another way in would lose what the agent knows.
		if mode := (*modeError)(nil); errors.As(err, &mode) {
			a.close()
			return err
		}
		s.log.Info("the agent can't reopen its session", "path", path, "session", old, "error", err)
		s.tried = append(s.tried, path+": "+err.Error())
		if a.dead() {
			a.close()
			if a, err = launch(ctx, cfg, s.place, s.log); err != nil {
				return err
			}
		}
	}
	s.behind = s.place.AsOf
	s.agent = a
	return nil
}

func (s *session) stopAgent() {
	if s.agent != nil {
		s.agent.close()
		s.agent = nil
	}
}

// ready makes sure that there is an agent with a session, and stores which. It
// returns what the agent must be told before the turn's input, or nothing.
func (s *session) ready(ctx context.Context, t runtime.Turn) (preface string, err error) {
	if s.agent == nil || s.agent.dead() {
		if s.agent != nil {
			s.log.Info("the agent is gone, starting it again")
		}
		if err := s.connect(ctx); err != nil {
			return "", err
		}
	}
	switch {
	case s.seed:
		text, err := buildTranscript(t.History(ctx, 0), t.ID(), s.rt.cfg.TranscriptLimit)
		if err != nil {
			return "", fmt.Errorf("reading the log: %w", err)
		}
		if s.id == "" {
			if s.id, err = s.agent.newSession(ctx, s.rt.cfg.StartTimeout, s.place.Dir); err != nil {
				return "", err
			}
			s.path = PathNew
		}
		if text != "" {
			preface = seedPreface(text)
			s.path = PathSeeded
		}
	case s.behind > 0:
		text, err := buildTranscript(t.History(ctx, s.behind), t.ID(), s.rt.cfg.TranscriptLimit)
		if err != nil {
			return "", fmt.Errorf("reading the log: %w", err)
		}
		if text != "" {
			preface = catchUpPreface(text)
		}
	}
	if s.path == "" {
		return preface, nil
	}
	info := SessionInfo{Path: s.path, Tried: s.tried, TranscriptBytes: len(preface)}
	info.Agent, info.Version = s.agent.name()
	_, err = t.Step(ctx, "acp/session", runtime.Once, func(_ context.Context, st *runtime.Step) (any, error) {
		st.Emit(EventSession, "", info)
		st.SetRef(RefSession, s.id)
		return nil, nil
	})
	if err != nil {
		return "", err
	}
	s.thread.Refs[RefSession] = runtime.Ref{Value: s.id}
	s.path = ""
	return preface, nil
}

// RunTurn sends the turn's input as one prompt and stores what the agent does.
func (s *session) RunTurn(ctx context.Context, t runtime.Turn) error {
	preface, err := s.ready(ctx, t)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	var blocks []string
	if preface != "" {
		blocks = append(blocks, preface)
	}
	for _, m := range t.Input() {
		blocks = append(blocks, renderInput(m))
	}

	// ctx ends with the turn, and also when something can't be stored: the agent
	// must not work on without a record.
	ctx, abort := context.WithCancelCause(ctx)
	defer abort(nil)
	a := s.agent
	in := a.prompt(blocks)
	defer in.close()
	over, told := make(chan struct{}), make(chan struct{})
	watching := context.AfterFunc(ctx, func() {
		defer close(told)
		grace := graceFor(context.Cause(ctx), s.rt.cfg.CancelTimeout)
		if grace == 0 {
			a.proc.kill()
			return
		}
		late := time.AfterFunc(grace, func() {
			s.log.Warn("the agent did not stop in time, killing it")
			a.proc.kill()
		})
		defer late.Stop()
		a.cancel()
		<-over
	})

	first := s.id // whether this may be the session's first prompt to end
	if s.thread.Refs[RefPrompted].Value == s.id {
		first = ""
	}
	r := newRecorder(ctx, t, in, first, s.rt.settle)
	failed := r.run()
	if failed != nil {
		abort(failed)
		r.drain()
	}
	close(over)
	stopped := !watching()
	if stopped {
		<-told
	}
	if r.done.err == nil {
		// The agent has its memory now. After an error nobody knows, so the next
		// turn gives it again.
		s.seed, s.behind, s.place.AsOf = false, 0, 0
		if failed == nil {
			s.thread.Refs[RefPrompted] = runtime.Ref{Value: s.id}
		}
	}
	switch {
	case failed != nil:
		return failed
	case stopped:
		return context.Cause(ctx)
	}
	return r.outcome()
}

// Pause stops the agent and lets the Workspace save its files.
func (s *session) Pause(ctx context.Context) (map[string]string, error) {
	s.stopAgent()
	saved, err := s.rt.cfg.Workspace.Save(ctx, s.thread, s.place)
	if err != nil {
		return nil, err
	}
	behind := ""
	if s.place.AsOf > 0 {
		behind = strconv.FormatInt(s.place.AsOf, 10)
	}
	if behind == s.thread.Refs[RefBehind].Value {
		return saved, nil
	}
	refs := map[string]string{RefBehind: behind}
	maps.Copy(refs, saved)
	return refs, nil
}

// Close ends the agent. It takes a few seconds at most.
func (s *session) Close() error {
	s.stopAgent()
	return nil
}

// environment is what the agent runs with.
func environment(base, extra []string) []string {
	if base == nil {
		base = os.Environ()
	}
	return append(append([]string{}, base...), extra...)
}

// renderInput turns a message into text for the prompt.
func renderInput(m core.Message) string {
	switch m.Role {
	case "user", "":
		return m.Text
	case "child":
		return renderChild(m.Text)
	}
	return fmt.Sprintf("Message from %s:\n%s", m.Role, m.Text)
}

// renderChild describes how a child thread ended. The text is the JSON that
// botcore makes of it.
func renderChild(text string) string {
	var c struct {
		ThreadID string          `json:"thread_id"`
		Status   string          `json:"status"`
		Result   json.RawMessage `json:"result"`
		Error    string          `json:"error"`
	}
	if json.Unmarshal([]byte(text), &c) != nil || c.ThreadID == "" {
		return "A child thread of this conversation has finished:\n" + text
	}
	var b strings.Builder
	fmt.Fprintf(&b, "The child thread %s of this conversation has finished. Its status is %q.", c.ThreadID, c.Status)
	if c.Error != "" {
		b.WriteString("\nError: " + c.Error)
	}
	if len(c.Result) > 0 && string(c.Result) != "null" {
		var plain string
		if json.Unmarshal(c.Result, &plain) != nil {
			plain = string(c.Result)
		}
		b.WriteString("\nResult:\n" + plain)
	}
	return b.String()
}
