// Package daemon is the runner's view of the awman daemon beside it: sessions,
// which are Git clones, and commands, which run an agent in a sandbox. API is
// all the runner uses, so that a test can put a stand-in behind it.
package daemon

import (
	"context"
	"errors"
	"iter"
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
	// command finish first, so cancel before.
	CloseSession(ctx context.Context, id string) error

	// Recent returns the commands that were submitted to a session last, the
	// newest first and n at most, each with its result if it has ended.
	Recent(ctx context.Context, session string, n int) ([]Command, error)
	// CloseProfile submits the command that has awman finish with an agent's
	// settings profile in a session, which awman left busy. It stops a sandbox
	// of that profile, so it is only for the one who holds the thread. The
	// command has ended when awman is done.
	CloseProfile(ctx context.Context, key, session, agent, profile string) (Command, error)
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
}

// Status is what the daemon says about itself.
type Status struct {
	Version      string
	Capabilities []string
	// MaxJobs is how many commands awman runs at once for callers like this:
	// the lower of the daemon's limit and that of its worker feature.
	MaxJobs int
}

// The capabilities that the runner can't do without.
var Needed = []string{
	"labels", "idempotency", "event_ids", "command_cancel", "settings_profiles",
	"native_session_resume", "agent_automation", "automation_results", "structured_results",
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
}

// The states of a session's setup that the runner tells apart. Any other value
// means that it is still under way.
const (
	SetupReady  = "ready"
	SetupFailed = "failed"
)

// Session is awman's record of a clone.
type Session struct {
	ID string
	// Closing is set once the session is being closed or is closed.
	Closing bool
	// Setup is SetupReady, SetupFailed or a state on the way there, and
	// SetupError says why it failed.
	Setup, SetupError string
	Labels            map[string]string
}

// NewCommand describes a prompt to run.
type NewCommand struct {
	Session string
	// Agent is awman's name for the agent. Model may be empty.
	Agent, Model string
	// Prompt is passed as data. It can't be read as an option, whatever it
	// starts with.
	Prompt string
	// Profile names where the agent keeps its conversations. Once the agent of
	// a command with a profile was started, awman never runs the command again
	// by itself. It does if it died after it took the command from its queue
	// and before it started anything.
	Profile string
	// Resume is the agent's own id of the conversation to go on in, or empty to
	// start one.
	Resume string
	Labels map[string]string
	// Traceparent is the W3C header of the turn's trace, or empty.
	Traceparent string
}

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
	// Attempt is 1 unless awman took the command from its queue again after a
	// restart.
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
	// Message is the agent's last message.
	Message string
	// Pushed says that awman pushed the session's branch after this command,
	// and that it is on the remote at Commit. It is false if the command changed
	// nothing or the push failed.
	Pushed bool
	Commit string
	// Conversation is the agent's own id of the conversation it ran in.
	Conversation string
	// Sandbox is SandboxGone or SandboxLeft.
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

// Error is a refusal by awman.
type Error struct {
	// HTTP is the status of the answer, and Code awman's own name for the
	// problem, such as "session_not_ready".
	HTTP    int
	Code    string
	Message string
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
