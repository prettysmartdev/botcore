package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/lease"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// session is a thread's awman session while this runner holds the thread.
// botcore runs one turn at a time on it.
type session struct {
	rt     *Runtime
	thread runtime.Thread
	log    *slog.Logger
	// id is awman's id of the session.
	id string
	// address is where awman's sandboxes can reach a server on this machine. It
	// is only known with a journal.
	address string
	// conversation is the agent's own id of its conversation in this awman
	// session, or empty if it has none yet. stored is what the thread's ref
	// says of it, which is older after a turn that could not store anything
	// when it was stopped. With a journal, conversation is always empty: the
	// agent begins a new one for each command, and what was said before comes
	// from the thread's log. An agent that went on in its own would ask the
	// journal for other calls than the run before it.
	conversation, stored string
	// pushed says that the thread's branch is on the remote.
	pushed bool
	// snapshots says that awman takes snapshots of this session's files.
	snapshots bool
	// snapshot is the id in the thread's ref RefSnapshot, and last the session
	// in RefSession, both as botcore has them stored.
	snapshot, last string
	// want is what RefSnapshot should say and doesn't yet: a turn could not
	// store it when it ended. Empty says that the branch has all there is. It
	// is stored with the next step that can be, or by Pause.
	want *string
	// only is the session that alone has files of the thread, since awman
	// could not store a snapshot of them, or empty. unsaved is the same as
	// botcore has it stored, in RefUnsaved.
	only, unsaved string

	// since is the number of an event. All that a journal needs of the thread's
	// log is after it.
	since int64

	// tidying is the newest clean-up of snapshots, or nil. Only the goroutine
	// of the thread's turns reads and sets it.
	tidying *cleanup

	// owned is over when the runner no longer relies on botcore's lease of the
	// thread, or has given the thread up: the context that Open got.
	owned context.Context
	// times are those of awman's lease, for the length of botcore's.
	times lease.Times
	// ten is the lease of awman that the runner holds on the session, or nil,
	// and leased the epoch of the last one that it took.
	// tmu guards them.
	tmu    sync.Mutex
	ten    *tenure
	leased uint64
}

// errRerun says that awman started a command a second time.
var errRerun = errors.New("awman started the agent's command again by itself, so the runner stopped it")

// unanswered is the error of a command that awman may have or not.
type unanswered struct{ error }

func (u *unanswered) Unwrap() error { return u.error }

// conversationRefused has awman's codes for a command that it refused because
// of the conversation to go on in: the agent has no files of it, awman can't
// hand it to the agent any more, or the agent has another login by now than the
// one that the conversation ran with. awman refuses before it starts anything.
var conversationRefused = map[string]bool{
	"native_session_not_found":      true,
	"native_capability_unavailable": true,
	"credentials_changed":           true,
}

// after gives the context for what is left to do when a turn is over and its
// own context may be too: stopping the command. It lasts from its first use:
// for CancelWait if the runner has lost the thread by then, since another
// runner may be about to take it, and for StopWait otherwise.
type after struct {
	turn context.Context
	o    Options
	once sync.Once
	ctx  context.Context
	end  context.CancelFunc
}

func (a *after) context() context.Context {
	a.once.Do(func() {
		wait := a.o.StopWait
		if errors.Is(context.Cause(a.turn), core.ErrLeaseLost) {
			wait = a.o.CancelWait
		}
		a.ctx, a.end = context.WithTimeout(context.Background(), wait)
	})
	return a.ctx
}

func (a *after) close() { a.context(); a.end() }

// RunTurn runs the turn's input as one awman command and stores what the agent
// does. Without a journal it never starts a command for a turn that has had
// one. With one, a turn that runs again starts another, whose agent gets the
// finished calls from the journal.
func (s *session) RunTurn(ctx context.Context, t runtime.Turn) error {
	// The turn works under a lease of awman, and gives it up when it returns:
	// awman then kills whatever the turn could not stop.
	defer s.letGo()
	return s.unreached(s.run(ctx, t))
}

// run runs the turn, for as long as the runtime's limit allows.
func (s *session) run(ctx context.Context, t runtime.Turn) error {
	prompt := s.prompt(t.Input())
	size := len(prompt)
	if strings.HasPrefix(prompt, "-") {
		size++ // the client puts a line break before it
	}
	if size > daemon.MaxPrompt {
		return fmt.Errorf("the turn's input is %d bytes with its prefix, and awman takes %d at most", size, daemon.MaxPrompt)
	}
	limited, over, done := s.limit(ctx)
	defer done()
	rec := &recorder{s: s, t: t}
	end, recovered, err := s.agent(ctx, limited, t, rec, prompt)
	switch {
	case err == nil:
		// The limit is for the agent, and the agent is done.
		done()
		return s.finish(ctx, t, end, recovered, s.log.With("turn", t.ID(), "command", end.ID))
	case over() && ctx.Err() == nil:
		if !s.rt.cfg.Journal && end.Status == daemon.Done && end.Attempt <= 1 {
			// The agent was done before awman was told to stop it, and its work may be
			// pushed. A turn that says it failed would have somebody do it again.
			return s.finish(ctx, t, end, recovered, s.log.With("turn", t.ID(), "command", end.ID))
		}
		return s.overdue(ctx, t, rec, recovered)
	}
	if rec.cut {
		s.keep(ctx, t)
	}
	return err
}

// agent has awman run the prompt, and starts it again if that is safe. It returns
// the command that says how the turn ends. ctx is over when the runtime's limit is
// reached, and turn only when the turn itself is.
func (s *session) agent(turn, ctx context.Context, t runtime.Turn, rec *recorder, prompt string) (end daemon.Command, recovered string, err error) {
	// An earlier turn can have left the session broken: its command behind,
	// because awman was away when it was to be cancelled, or the session closed.
	if err := s.ready(ctx, t); err != nil {
		return end, Fresh, err
	}
	late := &after{turn: turn, o: s.rt.o}
	defer func() { late.close() }()
	var forgot, closed bool // what was done to get a refused command through
	// starts are the commands that awman took, and refusals those that it did not.
	starts, refusals := 1, 0
	for next := 1; ; {
		var try int
		rec.asked = true
		end, recovered, try, err = s.command(ctx, t, late, rec, prompt, next)
		next = try + 1
		if nothing := new(notStarted); errors.As(err, &nothing) && refusals < maxRefusals && ctx.Err() == nil && s.relied() && (gone[nothing.code] || !s.held(s.id)) {
			// awman started nothing, so the prompt can go in once more, with or
			// without a journal. ready takes a new lease, which is what was
			// missing. While awman can't stop an earlier sandbox, submit has
			// waited long enough.
			refusals++
			late.close()
			late = &after{turn: turn, o: s.rt.o}
			s.log.Warn("awman did not take the agent's command, submitting it once more", "turn", t.ID(), "code", nothing.code, "refusals", refusals)
			if err := s.ready(ctx, t); err != nil {
				return end, recovered, err
			}
			continue
		}
		if s.rt.cfg.Journal && starts < maxStarts && ctx.Err() == nil && (errors.Is(err, errRerun) || errors.As(err, new(*unanswered)) || err == nil && (wasInterrupted(end) || unpushed(end))) {
			starts++
			// The next command gets the whole time to be stopped in.
			late.close()
			late = &after{turn: turn, o: s.rt.o}
			// A new command, whose agent gets back what is stored.
			failure := ""
			if end.Result != nil {
				failure = end.Result.FailureCode
			}
			s.log.Warn("the agent's command was interrupted, starting another one", "turn", t.ID(), "command", end.ID, "code", failure, "start", starts)
			if err := s.ready(ctx, t); err != nil {
				return end, recovered, err
			}
			rec.rerun, closed = true, false
			continue
		}
		if err != nil {
			rec.cut = true
			return end, recovered, err
		}
		log := s.log.With("turn", t.ID(), "command", end.ID)
		if !closed && refusedAs(end, profileBusy) {
			// awman has not finished with the profile of an earlier run, and
			// refuses every command with it until it is closed. It started
			// nothing.
			closed = true
			log.Warn("awman left the agent's settings profile busy, closing it")
			err := s.closeProfile(ctx, t, try)
			if errors.As(err, new(*notStarted)) && refusals < maxRefusals && ctx.Err() == nil && s.relied() {
				// The lease ended just then, or awman was started again.
				refusals++
				closed = false
				err = s.ready(ctx, t)
			}
			if err != nil {
				return end, recovered, err
			}
			continue
		}
		if !forgot && recovered == Resumed && resumeRefused(end) {
			forgot = true
			// awman started nothing. The same prompt goes in once more, to a new
			// conversation, instead of failing this turn and all that follow.
			log.Warn("awman can't go on in the agent's conversation, starting a new one", "code", end.Result.FailureCode)
			if err := s.forget(ctx, t); err != nil {
				return end, recovered, err
			}
			continue
		}
		return end, recovered, nil
	}
}

// maxStarts is how many commands a journaled turn gets on one runner if they are
// interrupted. An agent that takes its sandbox down each time would otherwise
// be started for ever.
const maxStarts = 3

// maxRefusals is how often a turn asks awman again on one runner after awman refused
// something because the lease had ended just then. Nothing has started, so these don't
// count as starts.
const maxRefusals = 3

// interruptions has awman's codes for a command that ended for a reason that
// isn't the agent's.
var interruptions = map[string]bool{
	daemon.ExecutionLost:  true,
	"secrets_lost":        true,
	"runtime_wait_failed": true,
}

// stopped has awman's codes for a command that it cancelled itself: it was
// started again while the command ran under a lease, or the lease ended. Such
// a command did not finish, whatever its agent had done by then.
var stopped = map[string]bool{
	daemon.Restarted: true, daemon.LeaseExpired: true, daemon.LeaseLost: true, daemon.LeaseReleased: true,
}

// notStarted is the error of a command that awman refused before it took it:
// the runner's lease had ended, or awman still has a sandbox of the session to
// stop. awman keeps no such answer for the command's key.
type notStarted struct {
	code string
	error
}

func (n *notStarted) Unwrap() error { return n.error }

// unready has awman's codes for a command that it did not take, and takes
// later.
var unready = map[string]bool{daemon.CleanupPending: true}

// killed is the exit code of an agent whose sandbox was killed.
const killed = 137

// agentEnded is awman's code for a command whose agent ended with an exit code of its
// own.
const agentEnded = "step_failed"

// wasInterrupted reports whether a command that ended was cut off, and has not failed
// by itself.
func wasInterrupted(end daemon.Command) bool {
	switch {
	case end.Attempt > 1:
		return true
	case end.Result == nil:
		return false
	case end.Status == daemon.Cancelled:
		return stopped[end.Result.FailureCode]
	case end.Status != daemon.Failed:
		return false
	}
	return interruptions[end.Result.FailureCode] ||
		end.Result.FailureCode == agentEnded && end.Result.ExitCode == killed
}

// unpushed reports whether awman calls a command done and has no word on the push.
// awman does that if it is killed after the agent ended and before it had pushed the
// work, which is then only in the clone. An agent with a journal can go in once more:
// it does nothing again, and awman pushes after it.
func unpushed(end daemon.Command) bool {
	return end.Status == daemon.Done && (end.Result == nil || !end.Result.PushTried)
}

// ready makes the session fit for a command of the turn, and has the thread's
// refs say so.
func (s *session) ready(ctx context.Context, t runtime.Turn) error {
	if err := s.repair(ctx); err != nil {
		return err
	}
	// The refs name this session and its files before the agent can change
	// them: a session that the refs don't name counts as older.
	if err := s.sync(ctx, t); err != nil {
		return err
	}
	if s.only != "" && s.only != s.id {
		// The clone that alone had files of an earlier turn is not this one.
		// The ref goes with the next write, which is after this turn has
		// failed: the turn after this one goes on. If the runner dies in
		// between, the next turn says it once more, and never nobody does.
		s.only = ""
		return errLost
	}
	return nil
}

// resumeRefused reports whether awman refused the command because of the
// conversation that it was to go on in. awman does so before it starts
// anything.
func resumeRefused(end daemon.Command) bool {
	return end.Result != nil && conversationRefused[end.Result.FailureCode] && refusedAs(end, end.Result.FailureCode)
}

// profileBusy is awman's code for a command that it refused because it has not
// finished with the settings profile of an earlier run.
const profileBusy = "settings_profile_busy"

// refusedAs reports whether awman refused the command with the code, before
// it started anything.
func refusedAs(end daemon.Command, code string) bool {
	return end.Status == daemon.Failed && end.Attempt <= 1 && end.Result != nil && end.Result.FailureCode == code
}

// closeProfile has awman finish with the thread's settings profile. That
// stops a sandbox of the profile, so it is done only by the runner that holds
// the thread, which ctx stands for, and only when nothing of the thread is
// left to run. try is the number of the command that awman refused.
func (s *session) closeProfile(ctx context.Context, t runtime.Turn, try int) error {
	left, err := s.rt.api.Unfinished(ctx, s.id)
	switch {
	case ctx.Err() != nil:
		return context.Cause(ctx)
	case err != nil:
		return fmt.Errorf("asking awman what still runs in the thread's session: %w", clean(err))
	case len(left) > 0:
		return errors.New("awman refused the command as " + profileBusy + " while another command of the thread still runs")
	}
	// awman answers a key that it has seen with the command it had then, and the
	// turn may have to close the profile again.
	key, epoch := numbered("awman/close", try), s.epoch()
	c, err := s.rt.api.CloseProfile(ctx, string(t.ID())+"/"+key, s.id, s.rt.cfg.Agent, profile(s.thread.ID), epoch)
	if refused := daemon.Code(err); gone[refused] {
		s.disown(epoch, refused)
	}
	if err == nil {
		c, err = s.ended(ctx, c.ID)
	}
	switch code := daemon.Code(err); {
	case ctx.Err() != nil:
		return context.Cause(ctx)
	case gone[code] || unready[code]:
		return &notStarted{code, fmt.Errorf("closing the agent's settings profile: %w", clean(err))}
	case err != nil:
		return fmt.Errorf("closing the agent's settings profile: %w", clean(err))
	case wasInterrupted(c):
		return &notStarted{c.Result.FailureCode, fmt.Errorf("awman was stopped while it closed the agent's settings profile (%s)", c.Result.FailureCode)}
	case c.Status != daemon.Done:
		return errors.New("awman could not close the agent's settings profile, so it refuses the thread's commands as " + profileBusy)
	}
	return nil
}

// forget drops the agent's conversation, in the thread's ref too.
func (s *session) forget(ctx context.Context, t runtime.Turn) error {
	_, err := s.step(ctx, t, "awman/forget", 1, func(st *runtime.Step, _ int) (any, error) {
		st.SetRef(RefConversation, "")
		return nil, nil
	})
	if err != nil {
		return err
	}
	s.conversation, s.stored = "", ""
	return nil
}

// command submits the prompt as one command, stores what the agent does and
// returns the command as it ended. next is 1, or higher for the one more that a
// refused command gets, and each has its own step and its own key for awman.
// try is the number that the command got: with a journal, the numbers of an
// earlier run of the turn are passed over. recovered says how the agent got its
// memory.
func (s *session) command(ctx context.Context, t runtime.Turn, late *after, rec *recorder, prompt string, next int) (end daemon.Command, recovered string, try int, err error) {
	recovered = Fresh
	if s.conversation != "" {
		recovered = Resumed
	}
	var (
		cmd     daemon.Command
		refused string // awman's code, if it refused the command and started nothing
		unknown bool   // nobody knows whether awman has the command
		// own are the labels that only this command has.
		own = map[string]string{LabelTurn: string(t.ID())}
		// epoch is that of the lease that the command runs under.
		epoch uint64
	)
	if s.rt.cfg.Journal && s.rt.cfg.Snapshot != config.SnapshotTurn {
		if err := s.tidied(ctx); err != nil {
			return end, recovered, next, err
		}
	}
	a, err := s.begin(ctx, t, prompt)
	if err != nil {
		return end, recovered, next, err
	}
	// Each way out waits until the journal has stored what it can.
	defer a.end()
	// stop stops the agent. The journal takes nothing more from it, and that
	// isn't waited for first: the agent must go now.
	stop := func() {
		go a.end()
		end = s.stop(late.context(), own, cmd.ID)
	}
	// instead waits until the journal has let go of the attempt, and returns err,
	// or why the journal has failed. That can still happen after the agent was
	// stopped, for an output that is only taken by then, and no other command may
	// follow it.
	instead := func(err error) error {
		_, failed := a.settle()
		switch {
		case ctx.Err() != nil:
			return context.Cause(ctx)
		case failed != nil:
			return failed
		}
		return err
	}
	// Once: if this step began and never ended, and a turn without a journal ever
	// ran again, it would fail here instead of giving the agent the same prompt
	// twice. If the step had ended, the check after it does the same.
	try, err = s.step(ctx, t, "awman/start", next, func(st *runtime.Step, n int) (any, error) {
		if n > next {
			rec.rerun = true
		}
		if rec.rerun {
			recovered = Replayed
		}
		if s.rt.cfg.Journal {
			own[LabelStart] = strconv.Itoa(n)
		}
		// The request is not dropped when the turn has to stop: awman may have
		// read it by then, and would run a command that nobody knows of. So the
		// answer is waited for, a little longer than the turn lasts.
		submitting, done := context.WithCancel(context.WithoutCancel(ctx))
		defer done()
		defer context.AfterFunc(ctx, func() {
			wait := time.AfterFunc(s.rt.o.CancelWait/4, done)
			<-submitting.Done()
			wait.Stop()
		})()
		epoch = s.epoch()
		c, err := s.submit(submitting, st.IdempotencyKey(), daemon.NewCommand{
			Session: s.id, Agent: s.rt.cfg.Agent, Model: s.rt.cfg.Model, Prompt: prompt,
			Profile: profile(s.thread.ID), Resume: s.conversation,
			Labels: own, Secrets: a.secrets, Variables: a.variables, Yolo: s.rt.cfg.Journal, Plain: s.rt.cfg.Journal,
			Epoch: epoch,
		})
		if err != nil {
			switch c := daemon.Code(err); {
			case gone[c] || unready[c]:
				refused = c
			case c == "" && !errors.Is(err, daemon.ErrPromptTooLong):
				s.log.Warn("awman did not answer when the command was submitted", "error", err)
				unknown = true
			}
			return nil, clean(err)
		}
		cmd = c
		st.Emit(EventStart, "", Start{Agent: s.rt.cfg.Agent, Conversation: recovered, Stream: StreamText})
		return nil, nil
	})
	if err != nil {
		switch {
		case cmd.ID != "":
			// The command runs, and botcore doesn't know. Nobody would follow it.
			stop()
		case refused != "":
			go a.end()
			err = instead(&notStarted{refused, err})
		case unknown:
			go a.end()
			s.sweep(late.context(), own)
			// With a journal it can be tried again: should awman have the command
			// after all, its agent can do nothing, because its token is refused.
			err = instead(&unanswered{err})
		}
		return end, recovered, try, err
	}
	if cmd.ID == "" {
		// The step did not run: botcore answered with what it stored of an
		// earlier run of this turn. That run had its command.
		return end, recovered, try, errors.New("this turn was started before and had its command then; it is not started again")
	}
	log := s.log.With("turn", t.ID(), "command", cmd.ID)
	rec.a, rec.started = a, true

	// following ends with the turn, and also when something can't be stored:
	// the agent must not work on without a record.
	following, abort := context.WithCancelCause(a.ctx)
	defer abort(nil)
	// Another awman can answer after a restart. One without leases protects
	// nothing, so its command goes. Any other end of the lease is awman's to act on,
	// and shows in how the command ends.
	defer s.unprotected(func() { abort(errNoLeases) })()
	events := make(chan daemon.Event, 64)
	followed := make(chan error, 1)
	go func() {
		followed <- s.follow(following, cmd.ID, events)
		close(events)
	}()

	failed := rec.run(following, events)
	if failed != nil {
		abort(failed)
		for range events {
		}
	}
	lost := <-followed
	switch {
	case ctx.Err() != nil, a.failed() != nil:
		stop()
		return end, recovered, try, instead(errOver)
	case failed != nil:
		stop()
		return end, recovered, try, instead(failed)
	case errors.Is(context.Cause(following), errNoLeases):
		stop()
		return end, recovered, try, instead(errNoLeases)
	case lost != nil:
		log.Error("lost the command", "error", a.hidden(lost))
		stop()
		if errors.Is(lost, errRerun) {
			return end, recovered, try, instead(errRerun)
		}
		return end, recovered, try, instead(fmt.Errorf("the runner could not follow the agent's command: %w", clean(lost)))
	}

	end, err = s.ended(a.ctx, cmd.ID)
	if err != nil {
		stop()
		return end, recovered, try, instead(fmt.Errorf("asking awman how the command ended: %w", clean(err)))
	}
	if end.Result != nil && end.Status == daemon.Cancelled && gone[end.Result.FailureCode] {
		// What renews the lease may not know yet, and the next command needs another.
		s.disown(epoch, end.Result.FailureCode)
	}
	if s.rt.cfg.Journal {
		// The turn must not end well before all that the agent was given an
		// answer for is stored.
		last, failed := a.settle()
		switch {
		case ctx.Err() != nil:
			return end, recovered, try, context.Cause(ctx)
		case failed != nil:
			return end, recovered, try, failed
		case end.Status == daemon.Done && !a.heard.Load():
			return end, recovered, try, s.unheard()
		}
		shown := daemon.Result{}
		if end.Result != nil {
			shown = *end.Result
		}
		shown.Message, shown.FailureMessage = a.hide(shown.Message), a.hide(shown.FailureMessage)
		if end.Status == daemon.Done && last != "" {
			// awman has no message of aw's, and the journal has the answer.
			shown.Message = clip(last)
		}
		end.Result = &shown
	}
	return end, recovered, try, nil
}

// finish stores how the command ended, and makes the turn's outcome of it.
func (s *session) finish(ctx context.Context, t runtime.Turn, end daemon.Command, recovered string, log *slog.Logger) error {
	res := daemon.Result{}
	if end.Result != nil {
		res = *end.Result
	}
	stop := Stop{Recovered: recovered, Pushed: res.Pushed}
	var outcome error
	switch {
	case end.Attempt > 1:
		stop.Error = "second_attempt"
		outcome = errRerun
	case unpushed(end):
		// awman calls a command done whose agent had ended when awman was
		// killed, and never commits or pushes what it left. The files are in the
		// clone, and nothing says that they are anywhere else.
		log.Error("awman ended the command without a word on the push: was it started again in the middle?")
		stop.Error = "not_pushed"
		outcome = errors.New("awman ended the agent's command without pushing its work, as it does when it is started again just then; the files are in the thread's clone on that machine")
	case end.Status == daemon.Done:
		if res.Sandbox != daemon.SandboxGone && !s.rt.cfg.Journal {
			log.Warn("awman did not confirm that the command's sandbox is gone")
		}
	case end.Status == daemon.Cancelled && stopped[res.FailureCode]:
		// awman killed it: it was started again itself, or the runner's lease
		// ended because the runner stood still. Without a journal nobody knows
		// how far the agent got, so the turn stops here.
		log.Error("awman stopped the command", "code", res.FailureCode)
		stop.Error = res.FailureCode
		outcome = fmt.Errorf("awman stopped the agent's command before it was done (%s)", res.FailureCode)
	case end.Status == daemon.Cancelled:
		stop.Error = "cancelled"
		outcome = errors.New("the agent's command was cancelled in awman, and not by the runner")
	case imageFailed(end):
		log.Error("awman could not get the agent's image", "image", imageName(s.thread.Refs[RefRepo].Value, s.rt.cfg.Agent), "stage", res.FailureStage, "code", res.FailureCode, "error", res.FailureMessage)
		stop.Error = code(res.FailureCode)
		outcome = fmt.Errorf(imageText, stop.Error)
	default:
		log.Error("the command failed", "code", res.FailureCode, "error", res.FailureMessage)
		stop.Error = code(res.FailureCode)
		outcome = fmt.Errorf("the agent's command failed in awman (%s); the runner's log says more", stop.Error)
	}
	conv := s.conversation
	switch {
	case s.rt.cfg.Journal: // none is gone on in
	case res.Conversation != "":
		conv = res.Conversation
	case conversationRefused[res.FailureCode]:
		// Nothing was started. The next turn begins a new conversation instead
		// of failing like this one for ever.
		conv = ""
	}
	// A turn that ends well has its work on the thread's branch, and needs no
	// snapshot. Any other gets one, since its files are only on this machine.
	// A turn that pushed nothing in a clone that came from a snapshot is not
	// known to have that work on the branch, so it keeps a snapshot too.
	well := outcome == nil && (res.Pushed || s.target() == "")
	if well {
		none := ""
		s.want = &none
		if res.Pushed {
			s.only = ""
		}
	} else {
		stop.Unsaved = !s.snap(ctx, log)
	}
	var confirm func()
	_, err := s.step(ctx, t, "awman/end", 1, func(st *runtime.Step, _ int) (any, error) {
		confirm = s.point(st)
		if res.Message != "" {
			st.Emit(EventMessage, "", Text{res.Message})
		}
		if conv != s.stored {
			st.SetRef(RefConversation, s.ref(conv))
		}
		if res.Pushed && res.Commit != "" {
			st.SetRef(RefCommit, res.Commit)
		}
		st.Emit(EventStop, "", stop)
		return nil, nil
	})
	// The agent is where it is, whether botcore could store that or not.
	s.conversation = conv
	s.pushed = s.pushed || res.Pushed
	if err != nil {
		// What the refs should say stays wanted. Pause stores it, or the
		// next turn.
		return err
	}
	s.stored = conv
	if confirm != nil {
		confirm()
	}
	if well {
		// A thread that rests after finished work has no snapshot.
		s.tidy("")
	}
	return outcome
}

// unreached makes a turn's error fit for the thread's log. If botcore could
// not be reached, the error names the address that was tried, which is the
// operator's to know. The error keeps its kind and loses that text, and the
// runner's log gets it.
func (s *session) unreached(err error) error {
	// The SDK's own type for this is internal to it. What names an address is
	// an error of the network inside.
	var network net.Error
	if !errors.Is(err, core.ErrUnavailable) && !errors.As(err, &network) {
		return err
	}
	s.log.Error("botcore could not be reached", "error", err)
	return unreached{err}
}

// unreached is an error of the SDK without its text.
type unreached struct{ err error }

func (unreached) Error() string   { return "the runner could not reach botcore to store the turn's work" }
func (u unreached) Unwrap() error { return u.err }

// ref is the value of RefConversation for a conversation of this session.
func (s *session) ref(conversation string) string {
	if conversation == "" {
		return ""
	}
	return s.id + " " + conversation
}

// Pause stores the conversation that a stopped turn left, which that turn
// could not store itself.
func (s *session) Pause(context.Context) (map[string]string, error) {
	refs := map[string]string{}
	if s.conversation != s.stored {
		refs[RefConversation] = s.ref(s.conversation)
	}
	if tgt := s.target(); tgt != s.snapshot {
		refs[RefSnapshot] = tgt
	}
	if s.id != s.last {
		refs[RefSession] = s.id
	}
	if s.only != s.unsaved {
		refs[RefUnsaved] = s.only
	}
	if len(refs) == 0 {
		return nil, nil
	}
	return refs, nil
}

// Close leaves the awman session as it is: the next turn is often soon, and it
// goes on in the same clone and conversation.
func (s *session) Close() error {
	s.letGo()
	s.rt.epochs.forget(s.thread)
	return nil
}

// prompt is the text that the agent gets for a turn.
func (s *session) prompt(input []core.Message) string {
	var blocks []string
	if p := s.thread.Refs[RefPromptPrefix].Value; p != "" {
		blocks = append(blocks, p)
	}
	for _, m := range input {
		switch m.Role {
		case "user", "":
			blocks = append(blocks, m.Text)
		case "child":
			blocks = append(blocks, "A child thread of this conversation has finished:\n"+m.Text)
		default:
			blocks = append(blocks, fmt.Sprintf("Message from %s:\n%s", m.Role, m.Text))
		}
	}
	return strings.Join(blocks, "\n\n")
}

// profile is the name under which awman keeps the agent's conversations of a
// thread. awman allows lower-case letters, digits, "-" and "_", 63 at most.
func profile(id core.ThreadID) string {
	return "t-" + strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '-':
			return r
		case r >= 'A' && r <= 'Z':
			return r + 'a' - 'A'
		}
		return '_'
	}, string(id))
}

// repair makes the session fit for a turn. If awman closed it since the last
// one, the thread gets a new clone. Then everything that still runs in it is
// stopped.
func (s *session) repair(ctx context.Context) error {
	return s.rt.patient(ctx, func() error { return s.repairOnce(ctx) })
}

func (s *session) repairOnce(ctx context.Context) error {
	if err := s.reach(ctx); err != nil {
		return err
	}
	sess, err := s.rt.api.Session(ctx, s.id)
	switch {
	case daemon.NotFound(err), err == nil && sess.Closing:
		s.log.Warn("the thread's awman session is gone, making a new one", "session", s.id)
		if err := s.rt.attach(ctx, s); err != nil {
			return err
		}
		// The agent's conversations were files of the old clone.
		s.conversation = ""
		if err := s.claim(ctx); err != nil {
			return err
		}
		return s.quiet(ctx)
	case err != nil:
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("asking awman about the thread's session: %w", clean(err))
	}
	// awman kills what an earlier lease left running.
	if err := s.claimFrom(ctx, sess.Epoch); err != nil {
		return err
	}
	return s.quiet(ctx)
}

// quiet stops every command of the session that is queued or running, and
// waits until awman says that each has ended. An earlier owner of the thread
// can have left one: awman goes on with a command whose caller is gone. It is
// only for a runner that holds the thread.
func (s *session) quiet(ctx context.Context) error {
	left, err := s.rt.api.Unfinished(ctx, s.id)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fmt.Errorf("asking awman what still runs in the thread's session: %w", clean(err))
	}
	for _, c := range left {
		s.log.Warn("stopping a command that an earlier turn left behind", "command", c.ID, "status", c.Status)
		if err := s.rt.api.Cancel(ctx, c.ID); err != nil && !daemon.NotFound(err) {
			return fmt.Errorf("stopping a command that an earlier turn left behind: %w", clean(err))
		}
	}
	for _, c := range left {
		end, err := s.ended(ctx, c.ID)
		switch {
		case daemon.NotFound(err):
			continue
		case ctx.Err() != nil:
			return context.Cause(ctx)
		case err != nil:
			return fmt.Errorf("waiting for a command that an earlier turn left behind: %w", clean(err))
		}
		s.left(end, s.log.With("command", c.ID))
	}
	return nil
}

// left takes note of a command that was stopped: of the conversation it ran
// in, where the next turn goes on, and of a sandbox that may still be there.
func (s *session) left(end daemon.Command, log *slog.Logger) {
	if end.Result == nil {
		log.Warn("the command has ended, and awman did not say what became of its sandbox")
		return
	}
	if c := end.Result.Conversation; c != "" && !s.rt.cfg.Journal {
		s.conversation = c
	}
	// A command that never started has no sandbox, and awman says nothing of
	// one. This can't be told apart from a sandbox that awman lost track of.
	if end.Result.Sandbox != daemon.SandboxGone {
		log.Warn("the command has ended, but awman did not confirm that its sandbox is gone")
	}
}

// sweep stops the command with the labels own when nobody knows whether awman has
// it: the request to submit it got no answer. It looks for as long as ctx
// lasts, because the request can still be on its way. It leaves every other
// command alone: the runner may have lost the thread by now, and the next
// owner's command is in the same session.
func (s *session) sweep(ctx context.Context, own map[string]string) {
	for {
		left, err := s.rt.api.Unfinished(ctx, s.id)
		for _, c := range left {
			if carries(c, own) {
				s.stop(ctx, own, c.ID)
				return
			}
		}
		if sleep(ctx, s.rt.o.Poll) != nil {
			if err != nil {
				s.log.Error("could not find out whether awman has the turn's command; the runner goes on looking for it", "error", err)
				s.rt.chase(s.id, own, "", s.log)
			}
			return
		}
	}
}

// ended waits until the command has ended, and returns it. The daemon may be
// away for DaemonWait meanwhile.
func (s *session) ended(ctx context.Context, id string) (daemon.Command, error) {
	var away time.Time // since when the daemon hasn't answered
	for {
		c, err := s.rt.api.Command(ctx, id)
		switch {
		case err == nil && c.Ended():
			return c, nil
		case err == nil:
			away = time.Time{}
		case daemon.Code(err) != "" || ctx.Err() != nil:
			return daemon.Command{}, err
		case away.IsZero():
			away = time.Now()
		case time.Since(away) > s.rt.o.DaemonWait:
			return daemon.Command{}, err
		}
		if err := sleep(ctx, s.rt.o.Poll); err != nil {
			return daemon.Command{}, err
		}
	}
}

// carries reports whether a command has all the labels.
func carries(c daemon.Command, labels map[string]string) bool {
	for k, v := range labels {
		if c.Labels[k] != v {
			return false
		}
	}
	return true
}

// stop cancels a command and waits until awman says that it has ended, for as
// long as ctx lasts. It returns the command as it ended, or an empty one if awman
// did not say. What it can't stop, the next turn or the next owner stops in quiet.
func (s *session) stop(ctx context.Context, own map[string]string, id string) (end daemon.Command) {
	log := s.log.With("command", id)
	for {
		err := s.rt.api.Cancel(ctx, id)
		if err == nil || daemon.NotFound(err) {
			break
		}
		if daemon.Code(err) != "" {
			log.Error("could not cancel the command; its sandbox may still run", "error", err)
			return end
		}
		if sleep(ctx, s.rt.o.Poll) != nil {
			// awman is away. It still has the command, and can start it or go
			// on with it when it is back.
			log.Error("could not cancel the command, since awman is away; the runner goes on trying", "error", err)
			s.rt.chase(s.id, own, id, log)
			return end
		}
	}
	end, err := s.ended(ctx, id)
	switch {
	case daemon.NotFound(err):
	case err != nil:
		log.Error("awman did not say in time that the command has ended; its sandbox may still run", "error", err)
	default:
		s.left(end, log)
	}
	return end
}

// follow passes on the command's events until the last one. When the stream
// breaks, it goes on from the last event it saw. It gives up when the daemon
// has been away for too long.
func (s *session) follow(ctx context.Context, id string, out chan<- daemon.Event) error {
	var (
		cursor string
		away   time.Time // since when the daemon hasn't answered
		broke  bool      // the stream ended without its last event, or awman was away before it
		again  bool      // the command has ended, and the stream was read once more
	)
	if err := s.begun(ctx, id); err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		broke = true
	}
	opened := time.Now() // when awman had begun the command
	for {
		if broke {
			// Either the daemon is away, or it came back. It can have ended the
			// command then, or taken it from its queue a second time, and it says
			// neither in the stream. So the stream is only read again once awman
			// has said how the command stands.
			c, err := s.rt.api.Command(ctx, id)
			switch {
			case err == nil && c.Attempt > 1:
				return errRerun
			case err == nil && c.Ended() && again:
				return nil
			case err == nil:
				again, away, broke = c.Ended(), time.Time{}, false
			case daemon.Code(err) != "" || ctx.Err() != nil:
				return err
			case away.IsZero():
				away = time.Now()
			case time.Since(away) > s.rt.o.DaemonWait:
				return err
			}
			if broke {
				if err := sleep(ctx, s.rt.o.Poll); err != nil {
					return err
				}
				continue
			}
		}
		early := false
		for ev, err := range s.rt.api.Events(ctx, id, cursor) {
			if err != nil {
				break
			}
			if ev.Kind == daemon.EventWaiting {
				// awman has nothing of the command to listen to yet, and this stream
				// would look again only in a second, after the first events. So the
				// stream is opened again, until awman follows the command from its
				// start. After streamEarly the runner takes what it gets.
				if cursor == "" && time.Since(opened) < streamEarly {
					early = true
					break
				}
				continue
			}
			if ev.Attempt > 1 {
				return errRerun
			}
			cursor = ev.Cursor
			if ev.Kind == daemon.EventDone {
				return nil
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if early {
			if err := sleep(ctx, min(s.rt.o.Poll, streamRetry)); err != nil {
				return err
			}
			continue
		}
		broke = true
		if err := sleep(ctx, s.rt.o.Poll); err != nil {
			return err
		}
	}
}

// The stream of a command has to be there before awman's first event of it: awman
// passes on nothing that a stream has missed until its log has it, which is at the end
// for an agent that says little. awman has that first event some 50 ms after it took
// the command from its queue, and something to follow a few milliseconds after that
// moment. So the runner looks often whether the command has left the queue (begun), and
// then opens the stream again every streamRetry as long as awman says that it has
// nothing to follow (follow). A fixed wait in place of that was too long on a quick
// machine: the events of whole turns came only at their end.
const (
	// streamRetry is the pause before the stream is opened again.
	streamRetry = 5 * time.Millisecond
	// streamEarly is for how long after the command's start the runner opens the
	// stream again. Later it takes a stream that waits, and its events late.
	streamEarly = 2 * time.Second
	// queuePoll is how often the runner asks whether a command has left the queue.
	queuePoll = 20 * time.Millisecond
)

// begun waits until awman has started a command, so that its events come as they
// happen. A stream that is opened while the command is in awman's queue looks only once
// a second whether it has started, and misses the first events then. The events only
// come late if this and follow get it wrong. Its error is awman's or the end of ctx, or
// errRerun.
func (s *session) begun(ctx context.Context, id string) error {
	for {
		c, err := s.rt.api.Command(ctx, id)
		if err != nil {
			return err
		}
		if c.Attempt > 1 { // awman was away between two looks
			return errRerun
		}
		if c.Status != daemon.Queued {
			return nil
		}
		if err := sleep(ctx, min(s.rt.o.Poll, queuePoll)); err != nil {
			return err
		}
	}
}

// recorder stores what the agent does during one command. Events commit when
// their step ends, so a step is closed about a second after its first event.
type recorder struct {
	s     *session
	t     runtime.Turn
	steps int
	tools int
	a     *attempt // of the command
	// rerun says that an earlier run of the turn had a command.
	rerun bool
	// asked says that the runner began to submit a command in this run, started that
	// awman had one and the thread's log says so, and cut that the last one was not
	// followed to its end.
	asked, started, cut bool
	// found is the agent's own id of its conversation, once awman has given
	// it and until botcore has stored it.
	found string
}

// run stores the events until there are no more. It returns an error if
// something could not be stored.
func (r *recorder) run(ctx context.Context, events <-chan daemon.Event) error {
	if r.s.rt.cfg.Journal {
		// The journal has all that the agent does, once each. What it prints
		// comes again each time it is started, so that is not for the thread.
		for {
			select {
			case ev, ok := <-events:
				if !ok {
					return nil
				}
				r.s.log.Debug("agent", "kind", ev.Kind, "text", r.a.hide(ev.Text))
			case <-ctx.Done():
				return nil
			}
		}
	}
	for {
		var first daemon.Event
		select {
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			first = ev
		case <-ctx.Done():
			return nil
		}
		r.steps++
		// Once, because what the agent does can't be repeated.
		_, err := r.t.Step(ctx, "awman/"+strconv.Itoa(r.steps), runtime.Once, func(_ context.Context, st *runtime.Step) (any, error) {
			r.record(st, first)
			due := time.NewTimer(r.s.rt.o.Settle)
			defer due.Stop()
			for {
				select {
				case ev, ok := <-events:
					if !ok {
						return nil, nil
					}
					r.record(st, ev)
				case <-due.C:
					return nil, nil
				case <-ctx.Done():
					return nil, nil
				}
			}
		})
		if err != nil {
			return err
		}
		if r.found != "" {
			// The next turn goes on in it, also if this one is cut off.
			r.s.conversation, r.s.stored, r.found = r.found, r.found, ""
		}
	}
}

// record adds one event of awman to the step.
func (r *recorder) record(st *runtime.Step, ev daemon.Event) {
	switch ev.Kind {
	case daemon.EventOutput:
		// What goes to stderr is for the operator: it can name paths of the
		// machine.
		if ev.Stderr {
			r.s.log.Debug("agent", "stderr", ev.Text)
			return
		}
		st.Text(ev.Text + "\n")
	case daemon.EventConversation:
		if ev.Text != "" && ev.Text != r.s.conversation {
			// Stored now and not at the end: if the turn is cut off, the next one
			// goes on in this conversation.
			r.found = ev.Text
			st.SetRef(RefConversation, r.s.ref(ev.Text))
		}
	case daemon.EventActivity:
		switch ev.Activity {
		case daemon.ActivityThinking:
			st.Emit(EventThinking, "", Text{ev.Text})
		case daemon.ActivityToolUse:
			r.tools++
			id := strconv.Itoa(r.tools)
			st.Emit(EventToolCall, id, ToolCall{ID: id, Title: ev.Text, Status: "in_progress"})
		case daemon.ActivityMessage:
			// The whole message comes as text and at the end.
		default:
			st.Emit(EventActivity, "", Activity{Kind: ev.Activity, Summary: ev.Text})
		}
	}
}

// submit hands a command to awman. If awman still has a sandbox of the session
// to stop, it takes none, and the request is repeated for as long as awman may
// be away during a turn. awman keeps no such answer for the key.
func (s *session) submit(ctx context.Context, key string, c daemon.NewCommand) (daemon.Command, error) {
	for since := time.Now(); ; {
		cmd, err := s.rt.api.Submit(ctx, key, c)
		code := daemon.Code(err)
		if gone[code] {
			s.disown(c.Epoch, code)
		}
		if !unready[code] || time.Since(since) > s.rt.o.DaemonWait || !s.held(s.id) {
			return cmd, err
		}
		if sleep(ctx, s.rt.o.Poll) != nil {
			return cmd, err
		}
	}
}
