// Package runner is the botcore runtime that gives each thread a coding agent
// in a sandbox, by driving the awman daemon on the same machine. A thread has
// one awman session, which is a Git clone, and a turn is one awman command.
//
// The runner stays outside the sandbox. It holds botcore's lease, and nothing of
// botcore is inside an agent's image.
package runner

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/prettysmartdev/botcore/awman/internal/config"
	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/lease"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// The refs that say what a thread works on. They come from its bot or from the
// thread itself.
const (
	// RefRepo is the address of the repository to clone.
	RefRepo = "repo"
	// RefBase is the branch, tag or commit that the thread's branch starts
	// from. Without it, that is the repository's default branch.
	RefBase = "base"
	// RefPromptPrefix is text that comes before the input of every turn.
	RefPromptPrefix = "prompt_prefix"
)

// The refs that the runtime keeps on a thread.
const (
	// RefConversation is the awman session and the agent's own id of the
	// conversation in it, with a space between. The conversation's files are on
	// the machine of that session and nowhere else.
	RefConversation = "awman.conversation"
	// RefCommit is the last commit of the thread's branch that awman pushed.
	RefCommit = "awman.commit"
	// RefSnapshot is awman's id of a snapshot of the thread's files, which
	// holds work that is not on the thread's branch. Only awman knows what is
	// behind it. Without it, the branch has all there is.
	RefSnapshot = "awman.snapshot"
	// RefSession is the awman session that the thread last worked in. A
	// session of the thread that isn't this one has older files.
	RefSession = "awman.session"
	// RefUnsaved is the awman session that alone has files of the thread: a
	// turn left them there, and awman could not store a snapshot of them. It
	// is empty once a snapshot is stored or the work is pushed. If the thread
	// works in another session while it is set, the files are lost; the ref is
	// cleared only after a turn has failed to say so.
	RefUnsaved = "awman.unsaved"
	// RefJournal is the number of an event in the thread's log. What the next
	// turn has to know of the agent's conversation is after it.
	RefJournal = "awman.journal"
)

// LabelThread is the label that a thread's awman session carries, with the
// thread's id as its value. LabelTurn is the same for a command and its turn.
// With a journal a turn can have several commands, one for each time it ran, and
// LabelStart is the command's number among them. A runner that lost the thread
// must stop its own and no later one.
const (
	LabelThread = "botcore/thread"
	LabelTurn   = "botcore/turn"
	LabelStart  = "botcore/start"
)

// Options are the times that the runtime keeps. A zero value has its default.
type Options struct {
	// Poll is how often awman is asked while the runner waits for a clone or
	// for a command to end. The default is half a second.
	Poll time.Duration
	// Settle is how long what the agent did waits before it is stored. The
	// default is one second, so a crash costs about that much of the log.
	Settle time.Duration
	// CancelWait is how long the runner waits for awman to stop a command when
	// it has lost the thread. The default is 8 seconds: a turn is told to stop
	// when a third of botcore's lease is left, and that is 10 seconds of the
	// default 30.
	CancelWait time.Duration
	// StopWait is how long it waits when it still holds the thread: a client
	// cancelled the turn, or the turn failed. awman gives an agent time to
	// stop before it kills the sandbox, so the default is 20 seconds.
	StopWait time.Duration
	// Chase is for how long the runner goes on trying to cancel a command
	// that it could not cancel because awman was away, after the turn is over.
	// The default is an hour.
	Chase time.Duration
	// SnapshotWait is how long the runner waits for awman to store a snapshot
	// of a turn's files. The default is 20 seconds.
	SnapshotWait time.Duration
	// ReleaseWait is for how long the runner goes on asking awman to remove a
	// thread's older snapshots, in the background. The default is 5 minutes.
	ReleaseWait time.Duration
	// DaemonWait bounds a daemon outage or a competing first image import
	// before any command starts. The default is 30 seconds.
	DaemonWait time.Duration
	// Lease works out the times of awman's lease for a length of botcore's. The
	// default is lease.For. A test with a stand-in for awman has shorter ones.
	Lease func(botcore time.Duration) (lease.Times, error)
	// Journal serves the runtimes with journal = true. They are refused without
	// it.
	Journal JournalHost
	// Logger is optional. The default is slog.Default().
	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&o.Poll, 500*time.Millisecond)
	def(&o.Settle, time.Second)
	def(&o.CancelWait, 8*time.Second)
	def(&o.StopWait, 20*time.Second)
	def(&o.SnapshotWait, 20*time.Second)
	def(&o.ReleaseWait, 5*time.Minute)
	def(&o.Chase, time.Hour)
	def(&o.DaemonWait, 30*time.Second)
	if o.Lease == nil {
		o.Lease = lease.For
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return o
}

// Runtime is one [[runtime]] entry of the configuration, as botcore sees it.
type Runtime struct {
	cfg config.Runtime
	api daemon.API
	o   Options
	log *slog.Logger

	mu sync.Mutex
	// snapshots says whether awman has workspace snapshots, once it has been
	// asked.
	snapshots *bool
	// owner is the name under which this process holds its leases of awman,
	// and epochs counts them for each thread.
	owner  string
	epochs counts
}

// New makes the runtime for an entry of the configuration.
func New(cfg config.Runtime, api daemon.API, o Options) *Runtime {
	o = o.withDefaults()
	return &Runtime{cfg: cfg, api: api, o: o, log: o.Logger.With("runtime", cfg.Name), owner: owner()}
}

// Name is the entry's name.
func (r *Runtime) Name() string { return r.cfg.Name }

// Capabilities are all off without a journal. Without Replay, botcore fails a
// turn that lost its runner instead of starting it again, which is what
// on_interrupt = "stop" promises: the agent may have acted outside its
// workspace, and nothing here knows how far it got. With a journal, that knows,
// and the turn runs again.
func (r *Runtime) Capabilities() runtime.Capabilities {
	return runtime.Capabilities{Replay: r.cfg.Journal}
}

// Version is the version of what the runtime stores in steps and refs, not of
// the build.
func (r *Runtime) Version() string { return "1" }

// Open finds the thread's awman session on this machine, or has awman clone
// the repository for a new one, and stops what an earlier owner left running
// in it.
func (r *Runtime) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	// Nothing in an error may give away a ref's value: everyone who can read
	// the thread sees the error.
	repo := th.Refs[RefRepo].Value
	if repo == "" {
		return nil, fmt.Errorf("the thread has no ref %q, so there is no repository to work on", RefRepo)
	}
	if !r.cfg.Allows(repo) {
		return nil, fmt.Errorf("the runtime %q may not work on the repository in the thread's ref %q", r.cfg.Name, RefRepo)
	}
	// botcore says how long its lease is. awman's lease has to fit into the end
	// of it, with time for awman to stop the sandbox, or a sandbox could outlive
	// the runner's hold on the thread.
	if th.LeaseTTL <= 0 {
		return nil, errors.New("botcore did not say how long its lease on the thread lasts, so the runner can't take a lease of awman that ends in time")
	}
	times, err := r.o.Lease(th.LeaseTTL)
	if err != nil {
		r.log.Error("botcore's lease is too short for a sandbox", "error", err)
		return nil, err
	}
	base := th.Refs[RefBase].Value
	if err := checkRevision(base); err != nil {
		return nil, fmt.Errorf("the thread's ref %q %w", RefBase, err)
	}

	log := r.log.With("thread", th.ID, "epoch", th.Epoch)
	var s *session
	err = r.patient(ctx, func() (err error) {
		s, err = r.open(ctx, th, times, log)
		return err
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

// open finds or makes the thread's awman session and leaves nothing running
// in it.
func (r *Runtime) open(ctx context.Context, th runtime.Thread, times lease.Times, log *slog.Logger) (*session, error) {
	s := &session{
		rt: r, thread: th, log: log, pushed: th.Refs[RefCommit].Value != "",
		snapshot: th.Refs[RefSnapshot].Value, last: th.Refs[RefSession].Value,
		unsaved: th.Refs[RefUnsaved].Value, only: th.Refs[RefUnsaved].Value,
		owned: ctx, times: times,
	}
	// The lease is for the work of opening. The turn takes its own, and no
	// lease is held while the thread waits for one.
	defer s.letGo()
	// If the ref can't be read, the whole log is.
	s.since, _ = strconv.ParseInt(th.Refs[RefJournal].Value, 10, 64)
	if err := s.reach(ctx); err != nil {
		return nil, err
	}
	if err := r.attach(ctx, s); err != nil {
		return nil, err
	}
	id := s.id
	// With the lease, awman kills what an earlier owner left running. A new
	// session has it already.
	if err := s.claim(ctx); err != nil {
		return nil, err
	}
	if err := s.quiet(ctx); err != nil {
		return nil, err
	}
	// What a lost machine left behind goes, wherever the thread goes on.
	s.tidy(s.snapshot)
	if sess, conv, ok := strings.Cut(th.Refs[RefConversation].Value, " "); ok && sess == id {
		s.stored = conv
		if s.conversation == "" && !r.cfg.Journal {
			s.conversation = conv
		}
	}
	if s.conversation == "" && !r.cfg.Journal {
		// A turn that was cut off before its end could store nothing, and
		// awman has the conversation since the command ended. Without it, the
		// agent would forget all that it did in the clone.
		recent, err := r.api.Recent(ctx, id, lookBack)
		if err != nil {
			if ctx.Err() != nil {
				return nil, context.Cause(ctx)
			}
			return nil, fmt.Errorf("asking awman for the session's last commands: %w", clean(err))
		}
		for _, c := range recent {
			if c.Result == nil {
				continue // cut off as well, or not a prompt
			}
			if conversationRefused[c.Result.FailureCode] {
				break // what came before it can't be gone on in
			}
			if c.Result.Conversation != "" {
				s.conversation = c.Result.Conversation
				break
			}
		}
	}
	return s, nil
}

// attach finds the thread's session on this machine, or has awman make one if
// there is none.
func (r *Runtime) attach(ctx context.Context, s *session) error {
	th, log := s.thread, s.log
	snapshots, err := r.capable(ctx)
	if err != nil {
		return fmt.Errorf("asking awman what it can do: %w", clean(err))
	}
	found, ok, err := r.find(ctx, s)
	if err != nil {
		return err
	}
	if ok && s.last != "" && found.ID != s.last {
		// Another machine had the thread in between, so these files are older
		// than what the thread's refs point to.
		log.Warn("the thread last worked in another awman session, closing the one on this machine", "session", found.ID)
		if err := s.shut(ctx, found.ID, found.Epoch); err != nil {
			return fmt.Errorf("closing the thread's older session: %w", err)
		}
		ok = false
	}
	if ok {
		// A session from before awman had snapshots has none.
		s.id, s.snapshots = found.ID, snapshots && found.SnapshotKey != ""
		return nil
	}
	req := daemon.NewSession{
		Repo: th.Refs[RefRepo].Value, Branch: "botcore/" + string(th.ID), Base: th.Refs[RefBase].Value, Push: true,
		Labels: map[string]string{LabelThread: string(th.ID)}, Agents: []string{r.cfg.Agent},
	}
	// Once the branch is on the remote, the clone goes on from it, and the base
	// is only where it once began.
	if s.pushed {
		req.Base = ""
	}
	if snapshots {
		req.SnapshotKey = string(th.ID)
		if from := s.target(); from != "" {
			req.SnapshotFrom, req.Base = from, ""
		}
	} else if s.target() != "" {
		// The branch doesn't have what the snapshot has, and the clone never
		// starts from other files by itself.
		return errors.New("the thread's files are in a snapshot, and the awman on this machine has no snapshots")
	}
	id, err := r.create(ctx, s, req)
	if err != nil {
		return err
	}
	s.id, s.snapshots = id, snapshots
	return nil
}

// capable reports whether awman has workspace snapshots, as it said last. Each
// turn asks it anew, in reach, since awman can be another one by then.
func (r *Runtime) capable(ctx context.Context) (bool, error) {
	r.mu.Lock()
	known := r.snapshots
	r.mu.Unlock()
	if known != nil {
		return *known, nil
	}
	// Not under the lock: awman can take its time, and each thread waits
	// only for its own request.
	st, err := r.api.Status(ctx)
	if err != nil {
		return false, err
	}
	r.learn(st)
	return st.Snapshots, nil
}

// learn notes what awman says of itself.
func (r *Runtime) learn(st daemon.Status) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snapshots = &st.Snapshots
}

// find returns the thread's session on this machine that is ready, or "" if
// there is none. It closes one whose setup failed, and one whose setup is still
// under way for a lease that this runner doesn't hold: awman stops such a setup
// when the lease ends, or when somebody else takes the session over.
func (r *Runtime) find(ctx context.Context, own *session) (daemon.Session, bool, error) {
	th, log := own.thread, own.log
	none := daemon.Session{}
	found, err := r.api.Sessions(ctx, map[string]string{LabelThread: string(th.ID)})
	if err != nil {
		return none, false, fmt.Errorf("asking awman for the thread's session: %w", clean(err))
	}
	var live []daemon.Session
	for _, s := range found {
		switch {
		case s.Closing:
		case s.Setup == daemon.SetupFailed:
			log.Warn("closing a session whose setup failed", "session", s.ID, "error", s.SetupError)
			if err := own.shut(ctx, s.ID, s.Epoch); err != nil {
				return none, false, fmt.Errorf("closing a session that awman could not set up: %w", err)
			}
		case s.Setup != daemon.SetupReady && s.LeaseState != "":
			log.Warn("closing a session that awman was still setting up for an earlier owner", "session", s.ID)
			if err := own.shut(ctx, s.ID, s.Epoch); err != nil {
				return none, false, fmt.Errorf("closing a session that was being set up for an earlier owner: %w", err)
			}
		default:
			live = append(live, s)
		}
	}
	switch len(live) {
	case 0:
		return none, false, nil
	case 1:
		return live[0], true, r.ready(ctx, live[0].ID, th.Refs[RefRepo].Value, log)
	}
	// Each could have files that the other lacks, and nothing says which one
	// the last turn ran in. Somebody has to look.
	ids := make([]string, len(live))
	for i, s := range live {
		ids[i] = s.ID
	}
	log.Error("awman has more than one session for the thread; close all but the right one", "sessions", ids)
	return none, false, fmt.Errorf("awman has %d sessions for this thread on the runner's machine, and the runner can't tell which one is right", len(live))
}

// create has awman clone the repository, and waits until that is done. The
// session begins with a lease, which the runner keeps: awman stops a setup
// whose lease ran out.
func (r *Runtime) create(ctx context.Context, own *session, req daemon.NewSession) (string, error) {
	th, log := own.thread, own.log
	var last error
	// shut closes a clone that is of no use.
	shut := func(id, why string) {
		if err := own.shut(ctx, id, own.epoch()); err != nil {
			log.Warn("could not close a session "+why, "session", id, "error", err)
		}
	}
	for tries := 2; tries > 0; tries-- {
		// awman answers a key that it has seen with what it answered then, also
		// when that session failed or was closed since. So each clone has a key
		// of its own, which only protects the one request.
		var nonce [8]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return "", err
		}
		key := fmt.Sprintf("botcore/%s/e%d/%x", th.ID, th.Epoch, nonce)
		var s daemon.Session
		err := own.found(ctx, func(l daemon.Lease) (string, error) {
			req.Lease = &l
			made, err := r.api.CreateSession(ctx, key, req)
			s = made
			return made.ID, err
		})
		if errors.Is(err, errTaken) || errors.Is(err, errUnowned) {
			return "", err
		}
		var refused *daemon.Error
		if errors.As(err, &refused) && req.Base != "" && branchExists(refused.Message) {
			req.Base = ""
			tries++
			continue
		}
		if code := daemon.Code(err); req.SnapshotFrom != "" && snapshotUnusable[code] {
			return "", unusable(code)
		}
		if err != nil {
			if ctx.Err() != nil {
				return "", context.Cause(ctx)
			}
			return "", fmt.Errorf("asking awman for a clone: %w", clean(err))
		}
		if s.LeaseState != daemon.LeaseHeld || s.Epoch != own.epoch() {
			// An awman without leases takes no notice of the request for one.
			own.letGo()
			if err := r.api.CloseSession(ctx, s.ID, daemon.NoLease); err != nil {
				log.Warn("could not close a session that has no lease", "session", s.ID, "error", err)
			}
			return "", errNoLeases
		}
		if req.SnapshotKey != "" && s.SnapshotKey == "" {
			// An awman without snapshots takes no notice of the request for
			// them, and would start this clone from other files.
			shut(s.ID, "that has no snapshots")
			// Whatever awman said before, the next turn asks it again.
			r.mu.Lock()
			r.snapshots = nil
			r.mu.Unlock()
			return "", errors.New("awman made a clone without snapshots, though it says that it has them")
		}
		if last = r.ready(ctx, s.ID, req.Repo, log); last == nil {
			if own.held(s.ID) {
				return s.ID, nil
			}
			last = own.lost()
		}
		if ctx.Err() != nil {
			return "", last
		}
		var failed *setupFailed
		if errors.As(last, &failed) && req.SnapshotFrom != "" && snapshotUnusable[failed.code] {
			// The clone never starts from other files by itself: the thread's
			// log says that work was done which only the snapshot has.
			shut(s.ID, "whose setup failed")
			return "", unusable(failed.code)
		}
		if errors.Is(last, errImageBusy) {
			// The session failed before a command could start. Confirm its
			// close before patient tries another clone, within DaemonWait.
			if err := r.api.CloseSession(ctx, s.ID); err != nil {
				return "", fmt.Errorf("closing a session waiting for its image: %w", clean(err))
			}
			return "", last
		}
		if failed != nil && failed.notReady() != "" {
			// awman needs something that isn't there, such as the agent's image. A
			// second clone would only be refused later.
			shut(s.ID, "whose setup failed")
			return "", last
		}
		if errors.As(last, &failed) && req.Base != "" && branchExists(failed.why) {
			// The thread's branch is on the remote, and no ref said so: a turn
			// was pushed, and its end was not stored before the clone was lost.
			// The clone goes on from the branch. This does not count as a try.
			log.Warn("the thread's branch is on the remote already, going on from it")
			req.Base = ""
			tries++
		}
		shut(s.ID, "whose setup failed")
	}
	if last == nil {
		last = errors.New("awman closed the clone as soon as it was made")
	}
	return "", last
}

// ready waits until awman has set the session of a repository up.
func (r *Runtime) ready(ctx context.Context, id, repo string, log *slog.Logger) error {
	for {
		s, err := r.api.Session(ctx, id)
		switch {
		case err != nil:
			return fmt.Errorf("asking awman about the clone: %w", clean(err))
		case s.Closing:
			return errors.New("the thread's awman session was closed while the runner waited for it")
		case s.Setup == daemon.SetupReady:
			return nil
		case s.Setup == daemon.SetupFailed:
			// What awman says can hold the repository's address, which is a ref.
			failed := &setupFailed{why: s.SetupError, code: s.SetupCode, stage: s.SetupStage}
			if failed.notReady() != "" {
				// awman does this for its own default agent, whichever one the turn is for.
				log.Error("awman has the clone and could not get ready for the agent", "session", id, "stage", s.SetupStage, "code", s.SetupCode,
					"image", imageName(repo, "<the agent in awman's agents.default>"), "error", s.SetupError)
			} else {
				log.Error("awman could not set up the clone", "session", id, "stage", s.SetupStage, "code", s.SetupCode, "error", s.SetupError)
			}
			return failed
		}
		if err := sleep(ctx, r.o.Poll); err != nil {
			return err
		}
	}
}

// setupFailed is a clone that awman could not set up. What awman says of it
// can hold the repository's address, which is a ref, so the error's text does
// not have it.
type setupFailed struct{ why, code, stage string }

func (f *setupFailed) Error() string {
	if text := f.notReady(); text != "" {
		return text
	}
	return "awman could not clone the repository or set up its branch; the runner's log says why"
}

// branchExists reports whether awman refused a base because the branch that
// was to start from it is on the remote already. awman has no code for it.
func branchExists(why string) bool {
	return strings.Contains(why, "already exists on origin")
}

// Deleted closes the thread's sessions on this machine. What runs in them is
// stopped first, because awman lets a running command finish otherwise.
func (r *Runtime) Deleted(ctx context.Context, th runtime.Thread) error {
	found, err := r.api.Sessions(ctx, map[string]string{LabelThread: string(th.ID)})
	if err != nil {
		return clean(err)
	}
	log := r.log.With("thread", th.ID)
	for _, s := range found {
		if s.Closing {
			continue
		}
		if err := r.remove(ctx, th, s, log); err != nil {
			return err
		}
		log.Info("closed the session of a deleted thread", "session", s.ID)
	}
	// It works on a machine that never had the session, and botcore asks
	// again until it worked.
	on, err := r.capable(ctx)
	// Only for a repository that this runtime may work on, as in Open.
	if repo := th.Refs[RefRepo].Value; err == nil && on && repo != "" && r.cfg.Allows(repo) {
		var failed int
		_, failed, err = r.api.ReleaseSnapshots(ctx, repo, string(th.ID), everyEpoch, "")
		if err == nil && failed > 0 {
			return fmt.Errorf("awman could not remove %d of the deleted thread's snapshots", failed)
		}
	}
	return clean(err)
}

// deleteLease is how long the lease lasts with which a deleted thread's session
// is closed. It is not renewed: botcore sends the notice again.
const deleteLease = 10 * time.Second

// remove closes a session of a deleted thread. The thread has no owner any
// more, and botcore gives no epoch with the notice. So the runner takes the
// session over with the epoch after its last one, which has awman kill what a
// last owner still runs in it.
func (r *Runtime) remove(ctx context.Context, th runtime.Thread, found daemon.Session, log *slog.Logger) error {
	sess := &session{rt: r, thread: th, id: found.ID, log: log}
	if err := sess.quiet(ctx); err != nil {
		return err
	}
	err := r.api.CloseSession(ctx, found.ID, daemon.NoLease)
	if !gone[daemon.Code(err)] {
		return clean(err)
	}
	// The record is asked again: the lease can be a newer one by now.
	now, err := r.api.Session(ctx, found.ID)
	switch {
	case daemon.NotFound(err):
		return nil
	case err != nil:
		return clean(err)
	case now.Epoch >= daemon.MaxEpoch:
		return errors.New("the deleted thread's awman session has had the last epoch that there is, so nobody can close it")
	}
	epoch := now.Epoch + 1
	_, err = r.api.Claim(ctx, found.ID, daemon.Lease{Owner: r.owner, Epoch: epoch, TTL: deleteLease})
	switch {
	case daemon.NotFound(err):
		return nil // it was closed since
	case err != nil:
		return clean(err)
	}
	return clean(r.api.CloseSession(ctx, found.ID, epoch))
}

// checkRevision refuses a name that Git could read as an option or as more
// than one revision.
func checkRevision(rev string) error {
	switch {
	case strings.HasPrefix(rev, "-"):
		return errors.New("starts with a dash")
	case strings.Contains(rev, ".."):
		return errors.New(`holds ".."`)
	case strings.ContainsFunc(rev, func(c rune) bool { return unicode.IsSpace(c) || unicode.IsControl(c) }):
		return errors.New("holds a space or a control character")
	}
	return nil
}

// clean makes an error fit for a thread's log. A refusal by awman keeps its
// code and loses its text, which can name a path, an id or a repository.
// Anything else is about the connection to the daemon.
func clean(err error) error {
	var e *daemon.Error
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.Is(err, daemon.ErrPromptTooLong):
		return err
	case errors.As(err, &e):
		return fmt.Errorf("awman refused (%s)", code(e.Code))
	}
	return errAway
}

// errAway is what is left of an error that says that the daemon did not
// answer. Its own text can hold the socket's path.
var errAway = errors.New("the awman daemon did not answer")

// lookBack is how many of a session's last commands are looked through for
// the agent's conversation.
const lookBack = 20

// patient calls fn again for a daemon outage or a competing image import
// before commands start, for the same DaemonWait bound.
func (r *Runtime) patient(ctx context.Context, fn func() error) error {
	var away time.Time
	for {
		err := fn()
		switch {
		case (!errors.Is(err, errAway) && !errors.Is(err, errImageBusy)) || ctx.Err() != nil:
			return err
		case away.IsZero():
			away = time.Now()
		case time.Since(away) > r.o.DaemonWait:
			return err
		}
		if sleep(ctx, r.o.Poll) != nil {
			return context.Cause(ctx)
		}
	}
}

// noCode stands for a problem that awman has no name for.
const noCode = "no code"

// code returns awman's name for a problem if it looks like one.
func code(c string) string {
	if c == "" || len(c) > 64 || strings.ContainsFunc(c, func(r rune) bool {
		return !(r == '_' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
	}) {
		return noCode
	}
	return c
}

// sleep waits, unless ctx ends first.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// chase goes on trying to cancel a command that could not be cancelled because
// awman was away, so that it can't start, or run on, once awman is back. id is
// the command, or empty if nobody knows whether awman has it: it is then looked
// for by its own labels, once. It touches no other command, since the thread can
// have another owner by now.
func (r *Runtime) chase(session string, own map[string]string, id string, log *slog.Logger) {
	go func() {
		ctx, done := context.WithTimeout(context.Background(), r.o.Chase)
		defer done()
		wait := r.o.Poll
		for {
			err := r.cancelLeft(ctx, session, own, id)
			if err == nil {
				log.Warn("cancelled the turn's command after awman came back")
				return
			}
			if daemon.Code(err) != "" || errors.Is(err, errNothingLeft) {
				return
			}
			if sleep(ctx, wait) != nil {
				log.Error("gave up cancelling the turn's command; if awman has it, the thread's next turn stops it", "error", err)
				return
			}
			wait = min(wait*2, 5*time.Second)
		}
	}()
}

var errNothingLeft = errors.New("awman has no command of the turn")

func (r *Runtime) cancelLeft(ctx context.Context, session string, own map[string]string, id string) error {
	if id == "" {
		left, err := r.api.Unfinished(ctx, session)
		if err != nil {
			return err
		}
		for _, c := range left {
			if carries(c, own) {
				id = c.ID
			}
		}
		if id == "" {
			return errNothingLeft
		}
	}
	if err := r.api.Cancel(ctx, id); err != nil && !daemon.NotFound(err) {
		return err
	}
	return nil
}
