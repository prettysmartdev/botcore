package runner

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// TokenSecret is the variable from which the agent takes its token for the
// journal. aw's manifest has to name it.
const TokenSecret = "AW_JOURNAL_TOKEN"

// ManifestVariable has the name of the manifest that aw uses, one of awman's
// machine. Without it aw takes the repository's own, and awman refuses that.
const ManifestVariable = "AW_MANIFEST"

// JournalHost serves the journal to the agents in awman's sandboxes, each of
// which shows a token.
type JournalHost interface {
	// Begin has the host answer requests with this token until end is called.
	// It is called before awman gets the command, and not inside a step. ctx is
	// over when the turn has to stop, for whatever reason, and after end.
	//
	// end is called when the agent's command is over, when it is being stopped,
	// and as soon as the turn's ctx is over, because the lease is lost, the turn
	// is cancelled or the runner stops. It must first refuse the token, and then
	// return once all that the agent was given an answer for is stored or can't
	// be. When ctx is over it must return soon, since the thread can be another
	// runner's in a moment. It is called once, but possibly while Begin's caller
	// goes on. It returns the text of the last answer that the agent's model gave
	// in the turn, if any, which is what the turn has to say in the end.
	//
	// The token must not be in a step, a ref, an event, a log or an error.
	Begin(ctx context.Context, token string, a Attempt) (end func() string, err error)
}

// Attempt is one command of a turn, whose agent uses the journal.
type Attempt struct {
	// Turn stores the calls as steps. The runner's own keys begin with "awman/"
	// and go on with a number, or with start, end, forget, files or snapshot.
	Turn   runtime.Turn
	Thread runtime.Thread
	// Runtime has what a repeated call of a tool does, and when snapshots are
	// taken.
	Runtime config.Runtime
	// Session is awman's id of the thread's session, for snapshots. It must not
	// be in an error or an event.
	Session string
	// Address is where awman's sandboxes can reach a server on this machine. It
	// can differ from the last attempt's, if awman was started again.
	Address string
	// Fail stops the agent and has the turn fail with this error, for example
	// because something can't be stored. It returns at once, and the first
	// error counts. Everyone who can read the thread sees it.
	Fail func(error)
	// Heard is called when the agent has asked the journal for a call. An agent
	// that ends well without that has not used the journal at all. It may be
	// called more than once.
	Heard func()
	// Prompt is what the agent is given.
	Prompt string

	// turn is the turn's own ctx. That of Begin is also over when the journal has
	// failed.
	turn    context.Context
	session *session
}

// attempt is what a command has of the journal. Without one it does nothing.
type attempt struct {
	// ctx is over when the turn's is, or when the journal failed.
	ctx     context.Context
	turn    context.Context
	token   string
	secrets map[string]daemon.Secret
	// heard says that the agent has asked the journal for a call.
	heard atomic.Bool
	// variables are for the agent too, and not secret.
	variables map[string]string
	// settle ends the attempt, waits until the journal has let go of it, and
	// returns the last answer of the model, or why it failed, if it did.
	settle func() (last string, err error)
	// end does the same and ends ctx too.
	end func()
}

// begin makes a token for one command and has the journal accept it.
func (s *session) begin(ctx context.Context, t runtime.Turn, prompt string) (*attempt, error) {
	a := &attempt{ctx: ctx, turn: ctx, end: func() {}, settle: func() (string, error) { return "", nil }}
	if !s.rt.cfg.Journal {
		return a, nil
	}
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		return nil, err
	}
	a.token = base64.RawURLEncoding.EncodeToString(random)
	a.secrets = map[string]daemon.Secret{TokenSecret: daemon.Secret(a.token)}
	a.variables = map[string]string{ManifestVariable: s.rt.cfg.Manifest}
	var fail context.CancelCauseFunc
	a.ctx, fail = context.WithCancelCause(ctx)
	end, err := s.rt.o.Journal.Begin(a.ctx, a.token, Attempt{
		Turn: t, Thread: s.thread, Runtime: s.rt.cfg, Session: s.id, Address: s.address,
		Prompt: prompt, turn: ctx, session: s, Heard: func() { a.heard.Store(true) },
		Fail: func(err error) {
			if err == nil {
				err = errors.New("the journal failed, and didn't say why")
			}
			fail(a.hidden(err))
		},
	})
	if err != nil {
		fail(nil)
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, a.hidden(err)
	}
	once := sync.OnceValue(end)
	a.settle = func() (string, error) { return once(), a.failed() }
	a.end = func() { once(); fail(errAttemptOver) }
	// The token is refused in the moment the turn has to stop, and not only
	// once awman has stopped the agent.
	context.AfterFunc(ctx, func() { once() })
	return a, nil
}

// failed is why the journal had the attempt stopped, or nil.
func (a *attempt) failed() error {
	if err := context.Cause(a.ctx); a.turn.Err() == nil && !errors.Is(err, errAttemptOver) {
		return err
	}
	return nil
}

// unheard is how a turn fails whose agent has done its work without the journal.
// Nobody knows what it did, and a turn that is cut off runs again and would do all
// of that twice. So it must not look as if all were well.
func (s *session) unheard() error {
	return fmt.Errorf("the agent finished without asking the journal, so nothing that it did is recorded, and an interrupted turn would do it again: aw's manifest %q on awman's machine has to name the journal as its first hook", s.rt.cfg.Manifest)
}

// errAttemptOver ends the ctx of an attempt whose journal has not failed.
var errAttemptOver = errors.New("the attempt is over")

// hide takes the token out of a text. The agent has it in its environment, so
// it can print it. awman cuts long texts, so there can be only a piece of it.
func (a *attempt) hide(text string) string { return daemon.Hide(text, a.token, "[token]") }

func (a *attempt) hidden(err error) error {
	if text := err.Error(); a.hide(text) != text {
		return errors.New(a.hide(text))
	}
	return err
}
