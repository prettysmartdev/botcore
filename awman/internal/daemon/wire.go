package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// The shapes of awman's API, as far as the runner uses them.

type wireStatus struct {
	Version      string   `json:"version"`
	Capabilities []string `json:"capabilities"`
	// MaxJobs is what the whole daemon runs at once, and the worker feature has
	// its own limit below it. A command needs room under both.
	MaxJobs  int `json:"max_concurrent_jobs"`
	Features map[string]struct {
		MaxJobs *int `json:"max_concurrent_jobs"`
	} `json:"features"`
	// HostAccess is read by itself, so that a shape that isn't known counts as
	// none and doesn't break the rest.
	HostAccess json.RawMessage `json:"host_access"`
}

func (w wireStatus) status() Status {
	s := Status{Version: w.Version, Capabilities: w.Capabilities, MaxJobs: w.MaxJobs}
	s.Snapshots = slices.Contains(w.Capabilities, "workspace_snapshots")
	s.Secrets = slices.Contains(w.Capabilities, "command_secrets")
	s.Leases = slices.Contains(w.Capabilities, "session_leases")
	var access struct {
		Address string `json:"address"`
	}
	if json.Unmarshal(w.HostAccess, &access) == nil {
		s.HostAddress = access.Address
	}
	if m := w.Features["worker"].MaxJobs; m != nil && (s.MaxJobs <= 0 || *m < s.MaxJobs) {
		s.MaxJobs = *m
	}
	return s
}

// page is a page of a list.
type page[T any] struct {
	Items []T    `json:"items"`
	Next  string `json:"next_cursor"`
}

type wireNewSession struct {
	Type   string            `json:"session_type"`
	Repo   string            `json:"repo_url"`
	Branch string            `json:"branch,omitempty"`
	Base   string            `json:"base_ref,omitempty"`
	Push   bool              `json:"push"`
	Labels map[string]string `json:"labels,omitempty"`
	// Snapshots is left out for a session without them.
	Snapshots *wireSnapshots `json:"snapshots,omitempty"`
	Lease     *wireLease     `json:"lease,omitempty"`
	Agents    []string       `json:"agents,omitempty"`
}

// wireLease is a lease as a request has it.
type wireLease struct {
	Owner string `json:"owner"`
	Epoch uint64 `json:"epoch"`
	TTL   int64  `json:"ttl_ms"`
}

// wire checks a lease as awman would, so that one out of range is never sent:
// an awman that takes it for another would protect less than was asked for.
func (l Lease) wire() (*wireLease, error) {
	switch {
	case l.Owner == "" || utf8.RuneCountInString(l.Owner) > 200 || strings.ContainsFunc(l.Owner, unicode.IsControl):
		return nil, errors.New("a lease's owner needs a name of 1 to 200 characters, none of them a control character")
	case l.Epoch == NoLease || l.Epoch > MaxEpoch:
		return nil, fmt.Errorf("a lease's epoch is from 1 to %d", uint64(MaxEpoch))
	case l.TTL < time.Millisecond || l.TTL > LongestLease:
		// awman says itself which one is too short.
		return nil, fmt.Errorf("a lease lasts from %s to %s", ShortestLease, LongestLease)
	}
	return &wireLease{Owner: l.Owner, Epoch: l.Epoch, TTL: l.TTL.Milliseconds()}, nil
}

// wireHeld is awman's answer to a claim, and a session's word on its last
// lease.
type wireHeld struct {
	Epoch    uint64    `json:"epoch"`
	Expires  time.Time `json:"expires_at"`
	State    string    `json:"state"`
	Stopping []string  `json:"stopping"`
}

type wireSnapshots struct {
	Key  string `json:"key"`
	From string `json:"from,omitempty"`
}

type wireSession struct {
	ID         string `json:"id"`
	SessionID  string `json:"session_id"`
	Status     string `json:"status"`
	Setup      string `json:"setup_status"`
	SetupError *struct {
		Stage   string `json:"stage"`
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"setup_error"`
	Labels    map[string]string `json:"labels"`
	Snapshots *wireSnapshots    `json:"snapshots"`
	Lease     *wireHeld         `json:"lease"`
}

func (w wireSession) session() Session {
	s := Session{
		ID: or(w.ID, w.SessionID), Closing: w.Status == "closing" || w.Status == "closed",
		Setup: w.Setup, Labels: w.Labels,
	}
	if w.SetupError != nil {
		s.SetupStage, s.SetupCode, s.SetupError = w.SetupError.Stage, w.SetupError.Code, w.SetupError.Message
	}
	if w.Snapshots != nil {
		s.SnapshotKey = w.Snapshots.Key
	}
	if l := w.Lease; l != nil {
		// awman names the state only of a lease that is not held any more.
		s.Epoch, s.LeaseState = l.Epoch, or(l.State, LeaseHeld)
	}
	return s
}

type wireNewCommand struct {
	Session    string            `json:"session_id"`
	Subcommand string            `json:"subcommand"`
	Args       []string          `json:"args"`
	Labels     map[string]string `json:"labels,omitempty"`
	// Secrets has the values as they are, so this must never be printed.
	Secrets map[string]string `json:"secrets,omitempty"`
	// Epoch is left out for a session without a lease.
	Epoch *uint64 `json:"lease_epoch,omitempty"`
}

// epoch is an epoch as a request's body has it: nothing for NoLease.
func epoch(e uint64) (*uint64, error) {
	switch {
	case e == NoLease:
		return nil, nil
	case e > MaxEpoch:
		return nil, fmt.Errorf("a lease's epoch can be %d at most", uint64(MaxEpoch))
	}
	return &e, nil
}

type wireCommand struct {
	ID        string            `json:"id"`
	CommandID string            `json:"command_id"`
	Session   string            `json:"session_id"`
	Status    string            `json:"status"`
	Attempt   int               `json:"attempt"`
	Labels    map[string]string `json:"labels"`
	Result    *wireResult       `json:"result"`
}

type wireResult struct {
	Automation *struct {
		Conversation string `json:"native_session_id"`
		Cleanup      string `json:"cleanup_status"`
	} `json:"automation"`
	Failure *struct {
		Stage   string `json:"stage"`
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"failure"`
	Error   string `json:"error"`
	Exit    int    `json:"exit_code"`
	Message string `json:"final_message"`
	// Pushed is null if there was nothing to push or the push failed, and not
	// there at all if none was tried.
	Pushed wirePush `json:"pushed"`
}

// wirePush is the result's word on the push.
type wirePush struct {
	// Tried says that the result had the key, with a push or with null.
	Tried bool
	SHA   string
}

func (p *wirePush) UnmarshalJSON(b []byte) error {
	var push *struct {
		SHA string `json:"sha"`
	}
	if err := json.Unmarshal(b, &push); err != nil {
		return err
	}
	p.Tried = true
	if push != nil {
		p.SHA = push.SHA
	}
	return nil
}

func (w wireCommand) command() Command {
	c := Command{ID: or(w.ID, w.CommandID), Session: w.Session, Status: w.Status, Attempt: max(w.Attempt, 1), Labels: w.Labels}
	if c.Status == "pending" {
		// The older name.
		c.Status = Queued
	}
	if c.Ended() {
		c.Result = w.Result.result()
	}
	return c
}

func (w *wireResult) result() *Result {
	r := &Result{Sandbox: SandboxLeft}
	if w == nil {
		return r
	}
	r.Message, r.ExitCode = w.Message, w.Exit
	r.FailureMessage = w.Error
	if f := w.Failure; f != nil {
		r.FailureStage, r.FailureCode, r.FailureMessage = f.Stage, f.Code, or(f.Message, w.Error)
	}
	r.PushTried = w.Pushed.Tried
	if p := w.Pushed; p.SHA != "" {
		// The commit that git left in the clone, git.head_sha, is not proof of
		// anything on the remote.
		r.Pushed, r.Commit = true, p.SHA
	}
	if a := w.Automation; a != nil {
		r.Conversation = a.Conversation
		// Only this value says that awman saw the sandbox go. The others are
		// pending and failed.
		if a.Cleanup == "complete" {
			r.Sandbox = SandboxGone
		}
	}
	return r
}

type wireTakeSnapshot struct {
	Epoch uint64 `json:"lease_epoch"`
	// Wait is always sent, because awman waits if it isn't there.
	Wait   bool   `json:"wait"`
	Stored string `json:"stored,omitempty"`
}

type wireSnapshot struct {
	ID      string `json:"id"`
	State   string `json:"state"`
	Changed bool   `json:"changed"`
	Failure *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"failure"`
}

func (w wireSnapshot) snapshot() (Snapshot, error) {
	if !snapshotID(w.ID) {
		return Snapshot{}, errSnapshotID
	}
	s := Snapshot{ID: w.ID, State: w.State, Changed: w.Changed}
	switch w.State {
	case SnapshotPending, SnapshotStored:
	case SnapshotFailed:
		if f := w.Failure; f != nil {
			s.FailureCode, s.FailureMessage = f.Code, f.Message
		}
	default:
		return Snapshot{}, errors.New("awman's answer has no state of a snapshot that is known")
	}
	return s, nil
}

type wireRelease struct {
	Repo  string `json:"repo_url"`
	Key   string `json:"key"`
	Epoch uint64 `json:"lease_epoch"`
	// Keep is always sent. It is null if nothing is to be kept.
	Keep *string `json:"keep"`
}

type wireReleased struct {
	Removed int `json:"removed"`
	Failed  int `json:"failed"`
}

func or(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
