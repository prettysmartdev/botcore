package daemon

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Client is the API of the awman daemon behind a Unix socket. Only the user
// that the daemon runs as can use it.
type Client struct {
	http *http.Client
	// slow is for a call that has awman wait before it answers.
	slow *http.Client
	// limit is callLimit, and silence the longest wait for the next byte of an
	// event stream. Tests shorten them.
	limit, silence time.Duration
	find           func() (string, error)
}

var _ API = (*Client)(nil)

// Dial makes a client for the daemon at a socket. With an empty path it looks
// for the daemon where awman keeps its data: in $AWMAN_HOME, in
// $XDG_DATA_HOME/awman or in ~/.awman. It fails if no daemon has written its
// address there, but it doesn't connect. Ask Status for that.
func Dial(socket string) (*Client, error) {
	find := discover
	if socket != "" {
		find = func() (string, error) { return socket, nil }
	}
	if _, err := find(); err != nil {
		return nil, err
	}
	return &Client{http: newHTTP(find, headerLimit), slow: newHTTP(find, 0), limit: callLimit, silence: silenceLimit, find: find}, nil
}

// Socket is the path of the daemon's socket as it is now. A daemon that
// starts again can use another one.
func (c *Client) Socket() (string, error) { return c.find() }

// Close lets go of the connections that the client keeps for the next call.
func (c *Client) Close() {
	c.http.CloseIdleConnections()
	c.slow.CloseIdleConnections()
}

// ErrPromptTooLong is why Submit refuses a prompt of more than MaxPrompt bytes.
var ErrPromptTooLong = fmt.Errorf("the prompt is longer than the %d bytes that awman takes", MaxPrompt)

var (
	errNoKey = errors.New("a request that starts something needs an idempotency key")
	errNoID  = errors.New("awman's answer has no id")
)

// Status asks the daemon about itself.
func (c *Client) Status(ctx context.Context) (Status, error) {
	var w wireStatus
	if _, err := c.call(ctx, request{method: "GET", path: "/status"}, &w); err != nil {
		return Status{}, err
	}
	return w.status(), nil
}

// Sessions lists the active sessions that carry all the labels. A session that
// is being closed is not among them.
func (c *Client) Sessions(ctx context.Context, labels map[string]string) ([]Session, error) {
	q := url.Values{"status": {"active"}}
	for k, v := range labels {
		q.Add("label", k+"="+v)
	}
	items, err := list[wireSession](ctx, c, "/worker/sessions", q)
	if err != nil {
		return nil, err
	}
	out := make([]Session, 0, len(items))
	for _, w := range items {
		s := w.session()
		if s.ID == "" {
			return nil, errNoID
		}
		out = append(out, s)
	}
	return out, nil
}

// CreateSession starts a clone. The answer to a key that was used before is the
// one awman gave then, so its Setup can be out of date.
func (c *Client) CreateSession(ctx context.Context, key string, s NewSession) (Session, error) {
	if key == "" {
		return Session{}, errNoKey
	}
	body := wireNewSession{Type: "remote", Repo: s.Repo, Branch: s.Branch, Base: s.Base, Push: s.Push, Labels: s.Labels, Agents: s.Agents}
	if s.Lease != nil {
		l, err := s.Lease.wire()
		if err != nil {
			return Session{}, err
		}
		body.Lease = l
	}
	switch {
	case s.SnapshotKey != "":
		body.Snapshots = &wireSnapshots{Key: s.SnapshotKey, From: s.SnapshotFrom}
	case s.SnapshotFrom != "":
		return Session{}, errors.New("a session that starts from a snapshot needs a key for its own")
	}
	var w wireSession
	_, err := c.call(ctx, request{
		method: "POST", path: "/worker/sessions", header: http.Header{"Idempotency-Key": {key}}, body: body,
	}, &w)
	if err != nil {
		return Session{}, err
	}
	out := w.session()
	if out.ID == "" {
		return Session{}, errNoID
	}
	return out, nil
}

// Session asks for one session. awman still knows a session that is closed, for
// about a day.
func (c *Client) Session(ctx context.Context, id string) (Session, error) {
	path, err := item("/worker/sessions/", id, "")
	if err != nil {
		return Session{}, err
	}
	var w wireSession
	if _, err := c.call(ctx, request{method: "GET", path: path}, &w); err != nil {
		return Session{}, err
	}
	s := w.session()
	if s.ID == "" {
		return Session{}, errNoID
	}
	return s, nil
}

// CloseSession closes a session. It is no error if awman doesn't know it. awman
// cancels what is queued, and deletes the clone once nothing runs in it.
func (c *Client) CloseSession(ctx context.Context, id string, epoch uint64) error {
	path, err := item("/worker/sessions/", id, "")
	if err != nil {
		return err
	}
	q, err := epochQuery(epoch)
	if err != nil {
		return err
	}
	_, err = c.call(ctx, request{method: "DELETE", path: path, query: q, header: repeatable()}, nil)
	if NotFound(err) {
		return nil
	}
	return err
}

// epochQuery names an epoch in a request's address, or nothing for NoLease.
func epochQuery(epoch uint64) (url.Values, error) {
	switch {
	case epoch == NoLease:
		return nil, nil
	case epoch > MaxEpoch:
		return nil, fmt.Errorf("a lease's epoch can be %d at most", uint64(MaxEpoch))
	}
	return url.Values{"epoch": {strconv.FormatUint(epoch, 10)}}, nil
}

// Claim gets, renews or takes over the lease of a session. The request can be
// sent twice if a connection breaks: the second one renews.
func (c *Client) Claim(ctx context.Context, session string, l Lease) (Held, error) {
	path, err := item("/worker/sessions/", session, "/lease")
	if err != nil {
		return Held{}, err
	}
	body, err := l.wire()
	if err != nil {
		return Held{}, err
	}
	var w wireHeld
	if _, err := c.call(ctx, request{method: "PUT", path: path, header: repeatable(), body: body}, &w); err != nil {
		return Held{}, err
	}
	if w.Epoch != l.Epoch || w.Expires.IsZero() {
		return Held{}, errors.New("awman's answer is not the lease that was asked for")
	}
	return Held{Expires: w.Expires, Stopping: w.Stopping}, nil
}

// Release gives a lease up. Repeating it changes nothing.
func (c *Client) Release(ctx context.Context, session string, epoch uint64) error {
	path, err := item("/worker/sessions/", session, "/lease")
	if err != nil {
		return err
	}
	if epoch == NoLease {
		return errors.New("no epoch given")
	}
	q, err := epochQuery(epoch)
	if err != nil {
		return err
	}
	_, err = c.call(ctx, request{method: "DELETE", path: path, query: q, header: repeatable()}, nil)
	return err
}

// Recent returns the commands that were submitted to a session last. awman
// lists the newest first.
func (c *Client) Recent(ctx context.Context, session string, n int) ([]Command, error) {
	if session == "" || n < 1 || n > pageSize {
		return nil, errors.New("a session and a number that fits on a page are needed")
	}
	var p page[wireCommand]
	q := url.Values{"session_id": {session}, "limit": {strconv.Itoa(n)}}
	if _, err := c.call(ctx, request{method: "GET", path: "/worker/commands", query: q}, &p); err != nil {
		return nil, err
	}
	out := make([]Command, 0, len(p.Items))
	for _, w := range p.Items {
		id := w.command().ID
		if id == "" {
			return nil, errNoID
		}
		// The command itself, since it has the whole result.
		cmd, err := c.Command(ctx, id)
		if NotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, cmd)
	}
	return out, nil
}

// Unfinished lists a session's queued and running commands.
func (c *Client) Unfinished(ctx context.Context, session string) ([]Command, error) {
	if session == "" {
		return nil, errors.New("no session given")
	}
	var out []Command
	seen := map[string]bool{}
	// In this order, a command that starts between the two requests is found
	// twice and not missed.
	for _, status := range []string{Queued, Running} {
		items, err := list[wireCommand](ctx, c, "/worker/commands", url.Values{"session_id": {session}, "status": {status}})
		if err != nil {
			return nil, err
		}
		for _, w := range items {
			cmd := w.command()
			if cmd.ID == "" {
				return nil, errNoID
			}
			if seen[cmd.ID] {
				i := slices.IndexFunc(out, func(o Command) bool { return o.ID == cmd.ID })
				out[i] = cmd
				continue
			}
			seen[cmd.ID] = true
			out = append(out, cmd)
		}
	}
	return out, nil
}

// Submit queues a prompt. The answer to a key that was used before is the one
// awman gave then, so it says Queued however far the command has come. awman
// also repeats a refusal, for a day: after session_not_ready, only another key
// gets another answer.
func (c *Client) Submit(ctx context.Context, key string, n NewCommand) (Command, error) {
	switch {
	case key == "":
		return Command{}, errNoKey
	case len(literal(n.Prompt)) > MaxPrompt:
		return Command{}, ErrPromptTooLong
	}
	secrets, err := plainSecrets(n)
	if err != nil {
		return Command{}, err
	}
	h := http.Header{"Idempotency-Key": {key}}
	if n.Traceparent != "" {
		h.Set("Traceparent", n.Traceparent)
	}
	lease, err := epoch(n.Epoch)
	if err != nil {
		return Command{}, err
	}
	var w wireCommand
	_, err = c.call(ctx, request{
		method: "POST", path: "/worker/commands", header: h,
		body:    wireNewCommand{Session: n.Session, Subcommand: "exec prompt", Args: arguments(n), Labels: n.Labels, Secrets: secrets, Epoch: lease},
		secrets: n.Secrets,
	}, &w)
	if err != nil {
		return Command{}, err
	}
	cmd := w.command()
	if cmd.ID == "" {
		return Command{}, errNoID
	}
	return cmd, nil
}

// CloseProfile submits "awman agents profile close".
func (c *Client) CloseProfile(ctx context.Context, key, session, agent, profile string, lease uint64) (Command, error) {
	switch {
	case key == "":
		return Command{}, errNoKey
	case profile == "" || strings.HasPrefix(profile, "-") || agent == "":
		return Command{}, errors.New("a profile's name and its agent are needed, and the name can't start with a dash")
	}
	named, err := epoch(lease)
	if err != nil {
		return Command{}, err
	}
	var w wireCommand
	_, err = c.call(ctx, request{
		method: "POST", path: "/worker/commands", header: http.Header{"Idempotency-Key": {key}},
		body: wireNewCommand{Session: session, Subcommand: "agents profile close", Args: []string{profile, "--agent=" + agent}, Epoch: named},
	}, &w)
	if err != nil {
		return Command{}, err
	}
	cmd := w.command()
	if cmd.ID == "" {
		return Command{}, errNoID
	}
	return cmd, nil
}

var secretName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

// plainSecrets are the values of the command's secrets and variables as awman
// gets them. It refuses what awman would, with an error that never has a value in
// it.
func plainSecrets(n NewCommand) (map[string]string, error) {
	if len(n.Secrets)+len(n.Variables) > MaxSecrets {
		return nil, fmt.Errorf("a command can have %d secrets at most", MaxSecrets)
	}
	out := make(map[string]string, len(n.Secrets)+len(n.Variables))
	add := func(name, value string) error {
		_, twice := out[name]
		switch {
		case len(name) > maxSecretName || !secretName.MatchString(name):
			// The name isn't shown either: the two could have been mixed up.
			return errors.New("the name of a secret must be made of capital letters, digits and _")
		case value == "" || len(value) > MaxSecret || strings.Contains(value, "\x00"):
			return fmt.Errorf("the secret %s must have 1 to %d bytes and no zero byte", name, MaxSecret)
		case twice:
			return fmt.Errorf("%s is both a secret and a variable", name)
		}
		out[name] = value
		return nil
	}
	for name, value := range n.Secrets {
		if err := add(name, string(value)); err != nil {
			return nil, err
		}
	}
	for name, value := range n.Variables {
		if err := add(name, value); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// shortestPart is how much of a secret has to be at the end of a text to be
// taken for a piece of it.
const shortestPart = 8

// Hide puts word in the place of a secret in a text. If the text was cut off
// within the secret, its end is the secret's beginning, and that goes too. awman
// marks a cut with an ellipsis.
func Hide(text, secret, word string) string {
	if secret == "" {
		return text
	}
	text = strings.ReplaceAll(text, secret, word)
	rest, mark := strings.CutSuffix(text, "…")
	for n := min(len(secret)-1, len(rest)); n >= shortestPart; n-- {
		if strings.HasSuffix(rest, secret[:n]) {
			rest = rest[:len(rest)-n] + word
			if mark {
				rest += "…"
			}
			return rest
		}
	}
	return text
}

// arguments are what "awman exec prompt" gets. A value is joined to its option,
// so that one with a dash in front stays a value. After "--" awman reads no
// options, and what follows is the prompt.
//
// --automation makes awman keep a record of the run, which is what stops it
// from starting the command again after a crash, and what says in the end which
// conversation it was and whether the sandbox is gone. Its value require_full
// has awman go by the agent's own report of its state and nothing weaker. A run
// without a terminal always does. The other value, auto, would let awman fall
// back to guessing if it ever ran one of these commands with a terminal. awman
// takes the option only with a profile, so a command without a profile has
// neither, and awman does start that one again after a crash. awman refuses the
// option for aw, so a command can be Plain.
//
// awman puts a secret into the agent's environment only if an overlay asks for
// its name. awman stores the arguments, so they have the name and never the
// value.
func arguments(n NewCommand) []string {
	var args []string
	option := func(name, value string) {
		if value != "" {
			args = append(args, "--"+name+"="+value)
		}
	}
	option("agent", n.Agent)
	option("model", n.Model)
	option("settings-profile", n.Profile)
	if n.Profile != "" && !n.Plain {
		option("automation", "require_full")
	}
	if n.Yolo {
		args = append(args, "--yolo")
	}
	option("agent-session", n.Resume)
	names := slices.AppendSeq(slices.Collect(maps.Keys(n.Secrets)), maps.Keys(n.Variables))
	slices.Sort(names)
	for _, name := range names {
		option("overlay", "env("+name+")")
	}
	return append(args, "--", literal(n.Prompt))
}

// literal puts an empty line before a prompt that begins with a dash. awman
// 0.15 also looks behind "--", and refuses a prompt that as a whole reads as one
// of its options, such as "--yolo" or "--model=x and more". The line also helps
// where awman gives the prompt to an agent's own command line without a "--".
func literal(prompt string) string {
	if strings.HasPrefix(prompt, "-") {
		return "\n" + prompt
	}
	return prompt
}

// Command asks for one command.
func (c *Client) Command(ctx context.Context, id string) (Command, error) {
	path, err := item("/worker/commands/", id, "")
	if err != nil {
		return Command{}, err
	}
	var w wireCommand
	if _, err := c.call(ctx, request{method: "GET", path: path}, &w); err != nil {
		return Command{}, err
	}
	cmd := w.command()
	if cmd.ID == "" {
		return Command{}, errNoID
	}
	return cmd, nil
}

// Cancel asks awman to stop a command. It is no error if the command has ended.
func (c *Client) Cancel(ctx context.Context, id string) error {
	path, err := item("/worker/commands/", id, "/cancel")
	if err != nil {
		return err
	}
	_, err = c.call(ctx, request{method: "POST", path: path, header: repeatable()}, nil)
	return err
}

// item is the path of one thing. Without an id it would be the path of a list.
func item(before, id, after string) (string, error) {
	if id == "" {
		return "", errors.New("no id given")
	}
	return before + url.PathEscape(id) + after, nil
}

// pageSize is the most that awman puts on a page.
const pageSize = 500

// list reads a list to its end.
func list[T any](ctx context.Context, c *Client, path string, q url.Values) ([]T, error) {
	q.Set("limit", strconv.Itoa(pageSize))
	for try := 1; ; try++ {
		out, moved, err := pages[T](ctx, c, path, q)
		if !moved || try == 5 {
			return out, err
		}
	}
}

// pages reads a list from its start. moved says that awman refused a cursor. It
// does that if the last thing on a page has since left the list, for example
// because the command has ended, and then only a new start helps.
func pages[T any](ctx context.Context, c *Client, path string, q url.Values) (out []T, moved bool, err error) {
	q.Del("cursor")
	for {
		var p page[T]
		if _, err := c.call(ctx, request{method: "GET", path: path, query: q}, &p); err != nil {
			var e *Error
			return nil, q.Has("cursor") && errors.As(err, &e) && e.HTTP == http.StatusBadRequest, err
		}
		out = append(out, p.Items...)
		if p.Next == "" {
			return out, false, nil
		}
		if p.Next == q.Get("cursor") {
			return nil, false, errors.New("awman's list doesn't end")
		}
		q.Set("cursor", p.Next)
	}
}
