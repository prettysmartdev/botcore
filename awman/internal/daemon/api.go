// Package daemon is the runner's view of the awman daemon beside it: sessions,
// which are Git clones, and commands, which run an agent in a sandbox. API is
// all the runner uses, so that a test can put a stand-in behind it.
package daemon

import (
	"context"
	"errors"
	"iter"
	"time"
)

// API is what the runner asks of awman. Every call is one request to the
// daemon, and safe for concurrent use.
type API interface {
	// Status says which awman answers and what it can do.
	Status(ctx context.Context) (Status, error)

	// Sessions lists the sessions that aren't closed and carry all the labels.
	Sessions(ctx context.Context, labels map[string]string) ([]Session, error)
	// CreateSession starts a clone. The session is not ready when the call
	// returns: ask Session until Setup says so. A call with a key that was used
	// before, with the same request, returns the session of the first call.
	CreateSession(ctx context.Context, key string, s NewSession) (Session, error)
	Session(ctx context.Context, id string) (Session, error)
	// CloseSession closes a session and deletes its clone. awman lets a running
	// command finish first, so cancel before. epoch is that of the caller's
	// lease on the session, or NoLease for a session that has none.
	CloseSession(ctx context.Context, id string, epoch uint64) error

	// Claim gets the lease of a session, renews it, or takes the session over
	// from an owner with a lower epoch, whose work awman then stops. The lease
	// lasts for l.TTL from when awman reads the request. awman refuses with
	// LeaseLost an epoch that is lower than one it has seen, the same epoch
	// from another owner, and a renewal of a lease that has ended.
	Claim(ctx context.Context, session string, l Lease) (Held, error)
	// Release gives the lease of this epoch up. awman kills what still runs
	// under it. It is no error if it was released before.
	Release(ctx context.Context, session string, epoch uint64) error

	// Recent returns the commands that were submitted to a session last, the
	// newest first and n at most, each with its result if it has ended.
	Recent(ctx context.Context, session string, n int) ([]Command, error)
	// CloseProfile submits the command that has awman finish with an agent's
	// settings profile in a session, which awman left busy. It stops a sandbox
	// of that profile, so it is only for the one who holds the thread. The
	// command has ended when awman is done.
	// lease is the epoch of the caller's lease on the session, or NoLease.
	CloseProfile(ctx context.Context, key, session, agent, profile string, lease uint64) (Command, error)
	// Unfinished lists a session's commands that are queued or running.
	Unfinished(ctx context.Context, session string) ([]Command, error)
	// Submit queues a prompt. A call with a key that was used before, with the
	// same request, returns the command of the first call and starts nothing.
	Submit(ctx context.Context, key string, c NewCommand) (Command, error)
	Command(ctx context.Context, id string) (Command, error)
	// Cancel asks awman to stop a command. The command is not stopped when the
	// call returns: ask Command until it has ended.
	Cancel(ctx context.Context, id string) error
	// Events follows a command from after the given cursor, or from its start
	// if the cursor is empty. The sequence ends after the event Done, or with
	// an error. A caller that got an error can call again with the cursor of
	// the last event it saw.
	Events(ctx context.Context, id string, after string) iter.Seq2[Event, error]

	// TakeSnapshot saves a session's files as they are now, also while a
	// command runs. If nothing changed since the last snapshot, it returns that
	// one again. The session must have been created with a SnapshotKey.
	TakeSnapshot(ctx context.Context, session string, t TakeSnapshot) (Snapshot, error)
	// SnapshotState asks for the state and waits up to wait for a final one
	// (0 to 30 s).
	SnapshotState(ctx context.Context, session, id string, wait time.Duration) (Snapshot, error)
	// ReleaseSnapshots removes the snapshots of a repository and key that are
	// older than keep. An empty keep means that none is needed. One that was
	// taken with a higher epoch always stays.
	ReleaseSnapshots(ctx context.Context, repo, key string, epoch uint64, keep string) (removed, failed int, err error)
}

// NoLease stands for the epoch of a request that names no lease. awman takes 0
// for an epoch, and this client never claims it, so that a request whose epoch
// was forgotten names none instead of a lease.
const NoLease = 0

// MaxEpoch is the highest epoch that awman takes: the largest whole number
// that every reader of JSON takes.
const MaxEpoch = 1<<53 - 1

// The shortest and the longest lease that awman gives.
const (
	ShortestLease = 2 * time.Second
	LongestLease  = 10 * time.Minute
)

// awman's codes for what a lease refuses or ends. A command that ended with
// one of the last three was killed, and is Cancelled.
const (
	// LeaseRequired: the session has an owner, and the request names no epoch.
	LeaseRequired = "lease_required"
	// LeaseLost: the epoch is not that of the session's live lease. As the end
	// of a command: another owner took the session over.
	LeaseLost     = "lease_lost"
	LeaseExpired  = "lease_expired"
	LeaseReleased = "lease_released"
	// SessionNotFound: awman doesn't know the session, or it is closed.
	SessionNotFound = "session_not_found"
	// SessionClosing: the session is about to be closed, and takes nothing new.
	SessionClosing = "session_closing"
	// CleanupPending: awman could not yet stop the sandbox of an earlier
	// command in the session, and keeps trying.
	CleanupPending = "session_cleanup_pending"
	// Restarted is how a command under a lease ends that ran when awman
	// stopped: it is Cancelled, and whoever holds the lease starts another.
	Restarted = "daemon_restarted"
	// ExecutionLost is the same for a command in awman's automation mode, which
	// is Failed.
	ExecutionLost = "execution_lost"
)

// Lease is a claim to a session.
type Lease struct {
	// Owner names who holds it, in 1 to 200 characters. Only the same owner
	// can renew.
	Owner string
	// Epoch rises with each owner, from 1 to MaxEpoch.
	Epoch uint64
	// TTL is how long the lease lasts unless it is renewed, from ShortestLease
	// to LongestLease.
	TTL time.Duration
}

// Held is awman's answer to a claim.
type Held struct {
	// Expires is when the lease runs out, by awman's clock.
	Expires time.Time
	// Stopping are the commands that the claim ended: those of the last owner.
	Stopping []string
}

// Status is what the daemon says about itself.
type Status struct {
	Version      string
	Capabilities []string
	// MaxJobs is how many commands awman runs at once for callers like this:
	// the lower of the daemon's limit and that of its worker feature.
	MaxJobs int
	// Snapshots says that awman can take snapshots. The runner can do without.
	Snapshots bool
	// Secrets says that a command can have Secrets. Only the journal needs it.
	Secrets bool
	// Leases says that a session can have an owner lease. An awman without
	// them takes no notice of a lease in a request, and protects nothing.
	Leases bool
	// HostAddress is the address on which a process of this machine can listen
	// for awman's sandboxes, as awman gives it, or empty if awman gives none.
	// It can be another one after awman was started again.
	HostAddress string
}

// The capabilities that the runner can't do without.
var Needed = []string{
	"labels", "idempotency", "event_ids", "command_cancel", "settings_profiles",
	"native_session_resume", "agent_automation", "automation_results", "structured_results",
	"session_leases",
}

// Missing lists the needed capabilities that the daemon doesn't have.
func (s Status) Missing() []string {
	var missing []string
	for _, n := range Needed {
		found := false
		for _, c := range s.Capabilities {
			found = found || c == n
		}
		if !found {
			missing = append(missing, n)
		}
	}
	return missing
}

// NewSession describes a clone to make.
type NewSession struct {
	// Repo is the repository's address, and Branch the branch that the session
	// works on and pushes to.
	Repo, Branch string
	// Base is the branch, tag or commit that Branch starts from. Leave it empty
	// to go on from Branch as it is on the remote.
	Base string
	// Push has awman commit and push what a command left, after each one that
	// ended well.
	Push   bool
	Labels map[string]string
	// SnapshotKey is what the session's snapshots are kept under, in its
	// repository. Without one, the session has no snapshots.
	SnapshotKey string
	// SnapshotFrom is the snapshot that the session starts from, or empty. It
	// can't be used together with Base.
	SnapshotFrom string
	// Lease is the lease that the session begins with, or nil. Its time counts
	// from the request, so it has to be renewed while awman sets the session up.
	Lease *Lease
	// Agents are the agents whose images the setup prepares. Without any, that
	// is awman's default agent.
	Agents []string
}

// The states of a session's setup that the runner tells apart. Any other value
// means that it is still under way.
const (
	SetupReady  = "ready"
	SetupFailed = "failed"
)

// The stages in which something can fail because of the agent's image.
const (
	// StageReady and StageReadyTimeout are of a session's setup: the clone is
	// there, and awman makes itself ready for the agent, which is mostly to get
	// its image.
	StageReady        = "ready"
	StageReadyTimeout = "ready_timeout"
	// StageSetup is of a command: awman was still getting the agent's image.
	StageSetup = "setup"
)

// Session is awman's record of a clone.
type Session struct {
	ID string
	// Closing is set once the session is being closed or is closed.
	Closing bool
	// Setup is SetupReady, SetupFailed or a state on the way there, and
	// SetupError says why it failed.
	Setup, SetupError string
	// SetupCode is awman's code for why the setup failed, such as
	// snapshot_not_found, or empty.
	SetupCode string
	// SetupStage is how far the setup had come when it failed, such as
	// StageReady.
	SetupStage string
	Labels     map[string]string
	// SnapshotKey is the one that the session was created with.
	SnapshotKey string
	// Epoch is that of the session's last lease, and LeaseState what became of
	// it: LeaseHeld, LeaseEnded or LeaseFreed. Both are zero for a session that
	// never had one.
	Epoch      uint64
	LeaseState string
}

// The states of a session's last lease.
const (
	LeaseHeld = "held"
	// LeaseEnded: it expired. Only a higher epoch can use the session.
	LeaseEnded = "expired"
	// LeaseFreed: its owner released it.
	LeaseFreed = "released"
)

// NewCommand describes a prompt to run.
type NewCommand struct {
	Session string
	// Agent is awman's name for the agent. Model may be empty.
	Agent, Model string
	// Prompt is passed as data. It can't be read as an option, whatever it
	// starts with.
	Prompt string
	// Profile names where the agent keeps its conversations.
	Profile string
	// Resume is the agent's own id of the conversation to go on in, or empty to
	// start one.
	Resume string
	Labels map[string]string
	// Yolo has the agent work without asking for permission. awman does that by
	// itself for the commands of a runner, but not for aw, which wants to be
	// told.
	Yolo bool
	// Plain has awman run the agent without its automation mode, although the
	// command has a profile. awman refuses that mode for aw, which has nothing
	// that awman could go by. If awman is started again, it runs neither kind a
	// second time once it took the command from its queue: a plain one under a
	// lease ends with Restarted, and any other with ExecutionLost.
	Plain bool
	// Secrets are more variables for the agent's environment, by name. awman
	// keeps the values in memory and nowhere else. If it is started again
	// before the command has begun, the command fails with SecretsLost.
	Secrets map[string]Secret
	// Variables reach the agent in the same way, and are lost in the same way,
	// but are not secret: errors can have their values. awman has no other way to
	// give the agent a variable.
	Variables map[string]string
	// Traceparent is the W3C header of the turn's trace, or empty.
	Traceparent string
	// Epoch is that of the caller's lease on the session, or NoLease.
	Epoch uint64
}

// Secret is a value that must not be seen. Whatever prints it, a log or an
// error, gets a word in its place.
type Secret string

const hidden = "[secret]"

func (Secret) String() string   { return hidden }
func (Secret) GoString() string { return hidden }

// MarshalText hides the value from encoders too. What goes to awman is
// converted to a plain string first.
func (Secret) MarshalText() ([]byte, error) { return []byte(hidden), nil }

// The limits that awman has for the secrets of a command.
const (
	MaxSecrets    = 32
	MaxSecret     = 8 << 10
	maxSecretName = 128
)

// SecretsLost is awman's code for a command that it did not start, because it
// was started again itself and no longer had the command's secrets.
const SecretsLost = "secrets_lost"

// SnapshotIncomplete is awman's code for a snapshot that it didn't take, because
// it would leave out files. The Error says which.
const SnapshotIncomplete = "snapshot_incomplete"

// MaxPrompt is the longest prompt that awman takes, in bytes. A prompt that
// begins with a dash is sent with one more byte before it.
const MaxPrompt = 64 << 10

// The states of a command.
const (
	Queued    = "queued"
	Running   = "running"
	Done      = "done"
	Failed    = "error"
	Cancelled = "cancelled"
)

// Command is awman's record of a prompt.
type Command struct {
	ID, Session string
	// Status is one of the states above.
	Status string
	// Attempt is 1 unless awman took the command from its queue again, which it
	// doesn't do for a prompt.
	Attempt int
	// Labels are those that the command was submitted with.
	Labels map[string]string
	// Result is set once the command has ended.
	Result *Result
}

// Ended reports whether the command will do nothing more.
func (c Command) Ended() bool {
	return c.Status == Done || c.Status == Failed || c.Status == Cancelled
}

// The values of Result.Sandbox.
const (
	// SandboxGone: awman stopped and removed the sandbox.
	SandboxGone = "gone"
	// SandboxLeft: awman could not, or does not know, or never started one.
	// Something may still run.
	SandboxLeft = "left"
)

// Result is how a command ended.
type Result struct {
	// FailureCode and FailureMessage are awman's, and empty if it ended well.
	FailureCode, FailureMessage string
	// FailureStage is how far the command had come, such as StageSetup.
	FailureStage string
	// ExitCode is the agent's own if it ran Plain, unless its work could not be
	// pushed. For any other command it says little.
	ExitCode int
	// Message is the agent's last message.
	Message string
	// Pushed says that awman pushed the session's branch after this command,
	// and that it is on the remote at Commit. It is false if the command changed
	// nothing or the push failed.
	Pushed bool
	Commit string
	// PushTried says that awman's result has a word on the push, whether it
	// pushed or found nothing new. In a session that pushes it is false only if
	// awman did not end the command in its usual way: it calls a command done
	// whose agent had ended when awman was killed, and whose work it then never
	// committed or pushed.
	PushTried bool
	// Conversation is the agent's own id of the conversation it ran in.
	Conversation string
	// Sandbox is SandboxGone or SandboxLeft.
	// awman tells it only of a command that isn't Plain.
	Sandbox string
}

// The kinds of an Event.
const (
	// EventOutput is a line that the agent wrote. Text has it, and Stderr says
	// where it went.
	EventOutput = "output"
	// EventActivity is something the agent did. Activity says what kind, one of
	// the Activity constants, and Text has awman's short summary.
	EventActivity = "activity"
	// EventConversation gives the agent's own id of its conversation, in Text.
	EventConversation = "conversation"
	// EventDone is the last one: the command's result is stored.
	EventDone = "done"
	// EventWaiting says that this stream does not follow the command yet: awman has
	// nothing of it to listen to, and looks again only once a second. What the command
	// does before that, the stream gets late. See Client.Events.
	EventWaiting = "waiting"
)

// The kinds of activity.
const (
	ActivityMessage    = "message"
	ActivityToolUse    = "tool_use"
	ActivityToolResult = "tool_result"
	ActivityThinking   = "thinking"
)

// Event is one thing that happened in a command. Events of kinds that the
// runner has no use for are left out.
type Event struct {
	// Cursor is what Events takes to go on after this event.
	Cursor string
	// Attempt is the attempt of the command that the event belongs to.
	Attempt  int
	Kind     string
	Activity string
	Text     string
	Stderr   bool
}

// The states of a snapshot. The last two are final.
const (
	// SnapshotPending: the files are saved on this machine only.
	SnapshotPending = "pending"
	// SnapshotStored: another machine can start from it.
	SnapshotStored = "stored"
	SnapshotFailed = "failed"
)

// Snapshot is what a session's files were at one moment.
type Snapshot struct {
	// ID can be compared with another one. What is in it is awman's own.
	ID string
	// State is SnapshotPending, SnapshotStored or SnapshotFailed.
	State string
	// Changed is false if the session already had this snapshot, because
	// nothing had changed since. Only TakeSnapshot sets it.
	Changed bool
	// FailureCode and FailureMessage are awman's, and empty unless it failed.
	FailureCode, FailureMessage string
}

// TakeSnapshot says how to take a snapshot.
type TakeSnapshot struct {
	// Epoch counts the holders of the key. awman refuses one that is lower than
	// what it has seen.
	Epoch uint64
	// Wait has the call return when the state is final. Otherwise it returns
	// once the files are saved on this machine.
	Wait bool
	// Stored is the newest snapshot of the key that the caller has safely
	// noted, or empty. awman removes the older ones.
	Stored string
}

// Error is a refusal by awman.
type Error struct {
	// HTTP is the status of the answer, and Code awman's own name for the
	// problem, such as "session_not_ready".
	HTTP    int
	Code    string
	Message string
	// Path and Reason say what a snapshot would miss, if that is the problem.
	// The path is within the clone.
	Path, Reason string
}

func (e *Error) Error() string {
	if e.Code == "" {
		return "awman: " + e.Message
	}
	return "awman: " + e.Code + ": " + e.Message
}

// Code returns awman's name for the problem in err, or "" if err is not a
// refusal by awman.
func Code(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// NotFound reports whether awman said that the thing asked for isn't there.
func NotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.HTTP == 404
}
