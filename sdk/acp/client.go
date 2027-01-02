package acp

// This is the only file of the package that knows the protocol library. It
// turns what the agent sends into items, and the rest of the package works with
// those. A new version of the protocol should change nothing else.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	sdk "github.com/coder/acp-go-sdk"
)

// maxErrorData cuts the details an agent adds to an error.
const maxErrorData = 500

// agent is a running agent process and the ACP connection to it. It has at most
// one session, and one prompt at a time.
type agent struct {
	proc  *process
	conn  *sdk.ClientSideConnection
	log   *slog.Logger
	hello sdk.InitializeResponse
	mode  string // Config.Mode

	mu       sync.Mutex
	session  sdk.SessionId
	in       *arrivals // where updates go, or nil while there is no prompt
	replayed int       // pieces of conversation seen while loading
}

// launch starts the agent and agrees on the protocol with it. ctx bounds only
// the start.
func launch(ctx context.Context, cfg Config, place Place, log *slog.Logger) (*agent, error) {
	proc, err := startProcess(cfg.Command, environment(cfg.Env, place.Env), place.Dir, log)
	if err != nil {
		return nil, fmt.Errorf("starting the agent: %w", startError(cfg.Command[0], err))
	}
	a := &agent{proc: proc, log: log, mode: cfg.Mode}
	a.conn = sdk.NewClientSideConnection(client{a}, proc, proc.stdout)
	a.conn.SetLogger(log.With("part", "acp connection"))

	err = a.call(ctx, cfg.StartTimeout, "initialize", func(ctx context.Context) (err error) {
		a.hello, err = a.conn.Initialize(ctx, sdk.InitializeRequest{
			ProtocolVersion: sdk.ProtocolVersionNumber,
			ClientInfo:      &sdk.Implementation{Name: "botcore", Version: "1"},
			// No file system and no terminal: the agent has its own.
			ClientCapabilities: sdk.ClientCapabilities{},
		})
		return err
	})
	if err == nil && a.hello.ProtocolVersion != sdk.ProtocolVersionNumber {
		err = fmt.Errorf("the agent speaks version %d of ACP, and this runtime only version %d",
			a.hello.ProtocolVersion, sdk.ProtocolVersionNumber)
	}
	if err == nil && cfg.AuthMethod != "" {
		err = a.call(ctx, cfg.StartTimeout, "authenticate", func(ctx context.Context) error {
			_, err := a.conn.Authenticate(ctx, sdk.AuthenticateRequest{MethodId: sdk.AuthMethodId(cfg.AuthMethod)})
			return err
		})
	}
	if err != nil {
		a.close()
		return nil, err
	}
	return a, nil
}

// startError words the common reasons why a program can't be started the same in
// every SDK, because a turn that fails with one stores it.
func startError(program string, err error) error {
	why := ""
	switch {
	case errors.Is(err, exec.ErrNotFound), errors.Is(err, fs.ErrNotExist):
		why = "there is no such program, or no such directory"
	case errors.Is(err, fs.ErrPermission):
		why = "it may not be run"
	default:
		return err
	}
	return fmt.Errorf("%s: %s", program, why)
}

// name is what the agent calls itself.
func (a *agent) name() (name, version string) {
	if i := a.hello.AgentInfo; i != nil {
		return cleanText(i.Name), cleanText(i.Version)
	}
	return "", ""
}

// can reports whether the agent offers a way to reopen a session.
func (a *agent) can(path string) bool {
	switch path {
	case PathResume:
		return a.hello.AgentCapabilities.SessionCapabilities.Resume != nil
	case PathLoad:
		return a.hello.AgentCapabilities.LoadSession
	}
	return false
}

// dead reports whether the connection is gone. It doesn't come back.
func (a *agent) dead() bool {
	select {
	case <-a.conn.Done():
		return true
	case <-a.proc.exited:
		return true
	default:
		return a.proc.broken.Load()
	}
}

func (a *agent) close() { a.proc.close() }

// call makes a set-up request with a time limit. An agent that doesn't answer
// in time is killed, because nobody knows what state it is in.
func (a *agent) call(ctx context.Context, limit time.Duration, method string, fn func(context.Context) error) error {
	limited, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	// A write blocks while the agent doesn't read, and doesn't end with ctx.
	undo := context.AfterFunc(limited, a.proc.kill)
	err := fn(limited)
	undo()
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return context.Cause(ctx)
	case limited.Err() != nil:
		return fmt.Errorf("%s: the agent did not answer within %s", method, limit)
	}
	return fmt.Errorf("%s: %w", method, a.explain(err))
}

// newSession starts an empty session.
func (a *agent) newSession(ctx context.Context, limit time.Duration, dir string) (id string, err error) {
	var modes *sdk.SessionModeState
	err = a.call(ctx, limit, "session/new", func(ctx context.Context) error {
		r, err := a.conn.NewSession(ctx, sdk.NewSessionRequest{Cwd: dir, McpServers: []sdk.McpServer{}})
		if err == nil && r.SessionId == "" {
			err = errors.New("the agent gave no session id")
		}
		id, modes = string(r.SessionId), r.Modes
		return err
	})
	if err == nil {
		a.setSession(id)
		if err = a.setMode(ctx, limit, id, modes); err != nil {
			return "", err // no session to prompt: the next turn opens one again
		}
	}
	return id, err
}

// modeError is the error of a session that was opened again and then couldn't be set
// to the mode of the Config. The session is still the thread's.
type modeError struct{ error }

func (e *modeError) Unwrap() error { return e.error }

// setMode puts a session that was just opened into the mode of the Config, if it
// names one. opened is what the agent said about its modes, if it said it.
func (a *agent) setMode(ctx context.Context, limit time.Duration, id string, opened *sdk.SessionModeState) error {
	if a.mode == "" {
		return nil
	}
	if opened != nil {
		if string(opened.CurrentModeId) == a.mode {
			return nil
		}
		var offered []string
		for _, m := range opened.AvailableModes {
			offered = append(offered, cleanText(string(m.Id)))
		}
		if !slices.Contains(offered, a.mode) {
			return fmt.Errorf("session/set_mode: the agent doesn't offer the mode %q for this session. It has: %s", a.mode, strings.Join(offered, ", "))
		}
	}
	set := func(ctx context.Context) error {
		_, err := a.conn.SetSessionMode(ctx, sdk.SetSessionModeRequest{SessionId: sdk.SessionId(id), ModeId: sdk.SessionModeId(a.mode)})
		return err
	}
	// An agent can leave this request without an answer when it comes right after
	// the opening, and answer the same one a moment later. So it is asked once more
	// before the time is up, which kills it.
	first, cancel := context.WithTimeout(ctx, min(limit, modeAgain))
	defer cancel()
	answered := make(chan error, 1)
	go func() { answered <- set(first) }()
	select {
	case err := <-answered:
		if err == nil || first.Err() == nil {
			return a.call(ctx, limit, "session/set_mode", func(context.Context) error { return err })
		}
	case <-first.Done():
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	a.log.Info("the agent didn't answer session/set_mode, asking again", "session", id, "after", min(limit, modeAgain).String())
	return a.call(ctx, limit, "session/set_mode", set)
}

// modeAgain is how long session/set_mode waits for its answer before it is sent a
// second time.
const modeAgain = 5 * time.Second

// reopen resumes or loads a session. replayed is how many pieces of
// conversation the agent sent while it loaded.
func (a *agent) reopen(ctx context.Context, limit time.Duration, path, id, dir string) (replayed int, err error) {
	a.setSession(id)
	var modes *sdk.SessionModeState
	if path == PathResume {
		err = a.call(ctx, limit, "session/resume", func(ctx context.Context) error {
			r, err := a.conn.ResumeSession(ctx, sdk.ResumeSessionRequest{SessionId: sdk.SessionId(id), Cwd: dir, McpServers: []sdk.McpServer{}})
			modes = r.Modes
			return err
		})
	} else {
		err = a.call(ctx, limit, "session/load", func(ctx context.Context) error {
			r, err := a.conn.LoadSession(ctx, sdk.LoadSessionRequest{SessionId: sdk.SessionId(id), Cwd: dir, McpServers: []sdk.McpServer{}})
			modes = r.Modes
			return err
		})
	}
	if err == nil {
		if err = a.setMode(ctx, limit, id, modes); err != nil {
			err = &modeError{err}
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.replayed, err
}

func (a *agent) setSession(id string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.session, a.replayed = sdk.SessionId(id), 0
}

// prompt sends one prompt and returns at once. Everything the agent sends
// is put in the arrivals, and an itemDone comes last. That one always comes, at
// the latest when the process has ended.
func (a *agent) prompt(blocks []string) *arrivals {
	in := newArrivals()
	a.mu.Lock()
	a.in = in
	id := a.session
	a.mu.Unlock()

	content := make([]sdk.ContentBlock, len(blocks))
	for i, b := range blocks {
		content[i] = sdk.TextBlock(b)
	}
	go func() {
		r, err := a.conn.Prompt(context.Background(), sdk.PromptRequest{SessionId: id, Prompt: content})
		done := item{kind: itemDone}
		if err != nil {
			if a.dead() {
				// The library reports the end of the connection before it has
				// handed over the last updates.
				time.Sleep(100 * time.Millisecond)
			}
			done.err = a.explain(err)
			done.stop.Error = done.err.Error()
		} else {
			done.stop.Reason = cleanText(string(r.StopReason))
			if r.Usage != nil {
				done.stop.Usage = encode(r.Usage)
			}
		}
		a.mu.Lock()
		a.in = nil
		a.mu.Unlock()
		in.push(done)
	}()
	return in
}

// cancel asks the agent to stop its prompt. The prompt still has to end.
func (a *agent) cancel() {
	a.mu.Lock()
	id := a.session
	a.mu.Unlock()
	if err := a.conn.Cancel(context.Background(), sdk.CancelNotification{SessionId: id}); err != nil {
		a.log.Debug("sending the cancel failed", "error", err)
	}
}

// explain turns an error of the library into one for the reader of the log. The
// id of the session is taken out of what the agent says, because it is a ref and
// subscribers read the log.
func (a *agent) explain(err error) error {
	if a.dead() {
		return fmt.Errorf("the agent process ended (%s)", a.proc.state())
	}
	var re *sdk.RequestError
	if !errors.As(err, &re) {
		return err
	}
	a.mu.Lock()
	id := string(a.session)
	a.mu.Unlock()
	hide := func(s string) string {
		if id == "" {
			return s
		}
		return strings.ReplaceAll(s, id, "<session>")
	}
	msg := hide(cleanText(re.Message))
	if re.Code == sdk.NewAuthRequired(nil).Code {
		msg = "the agent needs a login or a key: " + msg
	}
	if data := hide(string(cleanJSON(re.Data))); data != "" && data != "{}" {
		if len(data) > maxErrorData {
			data = strings.ToValidUTF8(data[:maxErrorData], "") + "..."
		}
		msg += " " + data
	}
	return fmt.Errorf("%s (code %d)", msg, re.Code)
}

// client answers the agent's requests. The library calls it from its own
// goroutines, one notification at a time.
type client struct{ a *agent }

var _ sdk.Client = client{}

func (c client) SessionUpdate(_ context.Context, n sdk.SessionNotification) error {
	c.a.mu.Lock()
	defer c.a.mu.Unlock()
	if n.SessionId != c.a.session {
		c.a.log.Debug("ignored an update for another session", "session", n.SessionId)
		return nil
	}
	if c.a.in == nil {
		if n.Update.UserMessageChunk != nil || n.Update.AgentMessageChunk != nil {
			c.a.replayed++
		}
		return nil
	}
	if it, ok := translate(n.Update); ok {
		c.a.in.push(it)
	}
	return nil
}

func (c client) RequestPermission(ctx context.Context, p sdk.RequestPermissionRequest) (sdk.RequestPermissionResponse, error) {
	cancelled := sdk.RequestPermissionResponse{Outcome: sdk.NewRequestPermissionOutcomeCancelled()}
	c.a.mu.Lock()
	in, id := c.a.in, c.a.session
	c.a.mu.Unlock()
	if in == nil || p.SessionId != id {
		return cancelled, nil
	}
	req := &permission{
		Permission: Permission{Kind: "permission", ToolCall: toolCall(p.ToolCall), Options: []PermissionOption{}},
		ctx:        ctx,
		reply:      make(chan string, 1),
	}
	for _, o := range p.Options {
		req.Options = append(req.Options, PermissionOption{ID: cleanText(string(o.OptionId)), Name: cleanText(o.Name), Kind: string(o.Kind)})
	}
	in.push(item{kind: itemPermission, permission: req})
	select {
	case option := <-req.reply:
		if option == "" {
			return cancelled, nil
		}
		for _, o := range p.Options {
			if cleanText(string(o.OptionId)) == option { // the agent gets the id as it wrote it
				return sdk.RequestPermissionResponse{Outcome: sdk.NewRequestPermissionOutcomeSelected(o.OptionId)}, nil
			}
		}
		return cancelled, nil
	case <-ctx.Done():
		return cancelled, nil
	}
}

// translate turns an update into an item. It reports false for one that says
// nothing new.
func translate(u sdk.SessionUpdate) (item, bool) {
	event := func(typ, id string, data any) (item, bool) {
		return item{kind: itemEvent, event: typ, id: id, data: data}, true
	}
	switch {
	case u.UserMessageChunk != nil:
		// The turn's own input, which is in the log.
		return item{}, false
	case u.AgentMessageChunk != nil:
		if t := u.AgentMessageChunk.Content.Text; t != nil {
			return item{kind: itemText, id: messageID(u.AgentMessageChunk.MessageId), text: cleanText(t.Text)}, true
		}
	case u.AgentThoughtChunk != nil:
		if t := u.AgentThoughtChunk.Content.Text; t != nil {
			return event(EventThinking, messageID(u.AgentThoughtChunk.MessageId), &Text{cleanText(t.Text)})
		}
	case u.ToolCall != nil:
		t := u.ToolCall
		c := ToolCall{
			ID: cleanText(string(t.ToolCallId)), Title: cleanText(t.Title), Kind: string(t.Kind), Status: string(t.Status),
			Input: cleanJSON(t.RawInput), Output: cleanJSON(t.RawOutput),
		}
		if t.Name != nil {
			c.Name = cleanText(*t.Name)
		}
		if len(t.Content) > 0 {
			c.Content = encode(t.Content)
		}
		if len(t.Locations) > 0 {
			c.Locations = encode(t.Locations)
		}
		return event(EventToolCall, c.ID, &c)
	case u.ToolCallUpdate != nil:
		t := u.ToolCallUpdate
		c := toolCall(sdk.ToolCallUpdate{
			ToolCallId: t.ToolCallId, Name: t.Name, Title: t.Title, Kind: t.Kind, Status: t.Status,
			RawInput: t.RawInput, RawOutput: t.RawOutput, Content: t.Content, Locations: t.Locations,
		})
		return event(EventToolCall, c.ID, &c)
	case u.Plan != nil:
		p := Plan{Entries: []PlanEntry{}}
		for _, e := range u.Plan.Entries {
			p.Entries = append(p.Entries, PlanEntry{Content: cleanText(e.Content), Priority: string(e.Priority), Status: string(e.Status)})
		}
		return event(EventPlan, "", &p)
	case u.UsageUpdate != nil:
		v := Usage{Used: u.UsageUpdate.Used, Size: u.UsageUpdate.Size}
		if u.UsageUpdate.Cost != nil {
			v.Cost = encode(u.UsageUpdate.Cost)
		}
		return event(EventUsage, "", &v)
	case u.CurrentModeUpdate != nil:
		return event(EventMode, "", &Mode{ID: cleanText(string(u.CurrentModeUpdate.CurrentModeId))})
	}
	raw := encode(u)
	var kind struct {
		SessionUpdate string `json:"sessionUpdate"`
	}
	if raw == nil || json.Unmarshal(raw, &kind) != nil || kind.SessionUpdate == "" {
		return item{}, false
	}
	return event(ExtensionPrefix+kind.SessionUpdate, "", raw)
}

func messageID(id *sdk.MessageId) string {
	if id == nil {
		return ""
	}
	return cleanText(string(*id))
}

func toolCall(t sdk.ToolCallUpdate) ToolCall {
	c := ToolCall{ID: cleanText(string(t.ToolCallId))}
	if v, ok := t.Name.Value(); ok {
		c.Name = cleanText(v)
	}
	if v, ok := t.Title.Value(); ok {
		c.Title = cleanText(v)
	}
	if v, ok := t.Kind.Value(); ok {
		c.Kind = string(v)
	}
	if v, ok := t.Status.Value(); ok {
		c.Status = string(v)
	}
	if v, ok := t.RawInput.Value(); ok {
		c.Input = cleanJSON(v)
	}
	if v, ok := t.RawOutput.Value(); ok {
		c.Output = cleanJSON(v)
	}
	if v, ok := t.Content.Value(); ok {
		c.Content = encode(v)
	}
	if v, ok := t.Locations.Value(); ok {
		c.Locations = encode(v)
	}
	return c
}

// The rest of what an agent can ask for wasn't offered to it.

func (client) ReadTextFile(context.Context, sdk.ReadTextFileRequest) (r sdk.ReadTextFileResponse, err error) {
	return r, sdk.NewMethodNotFound(sdk.ClientMethodFsReadTextFile)
}

func (client) WriteTextFile(context.Context, sdk.WriteTextFileRequest) (r sdk.WriteTextFileResponse, err error) {
	return r, sdk.NewMethodNotFound(sdk.ClientMethodFsWriteTextFile)
}

func (client) CreateTerminal(context.Context, sdk.CreateTerminalRequest) (r sdk.CreateTerminalResponse, err error) {
	return r, sdk.NewMethodNotFound(sdk.ClientMethodTerminalCreate)
}

func (client) KillTerminal(context.Context, sdk.KillTerminalRequest) (r sdk.KillTerminalResponse, err error) {
	return r, sdk.NewMethodNotFound(sdk.ClientMethodTerminalKill)
}

func (client) TerminalOutput(context.Context, sdk.TerminalOutputRequest) (r sdk.TerminalOutputResponse, err error) {
	return r, sdk.NewMethodNotFound(sdk.ClientMethodTerminalOutput)
}

func (client) ReleaseTerminal(context.Context, sdk.ReleaseTerminalRequest) (r sdk.ReleaseTerminalResponse, err error) {
	return r, sdk.NewMethodNotFound(sdk.ClientMethodTerminalRelease)
}

func (client) WaitForTerminalExit(context.Context, sdk.WaitForTerminalExitRequest) (r sdk.WaitForTerminalExitResponse, err error) {
	return r, sdk.NewMethodNotFound(sdk.ClientMethodTerminalWaitForExit)
}

func (client) CreateElicitation(context.Context, sdk.CreateElicitationRequest) (r sdk.CreateElicitationResponse, err error) {
	return r, sdk.NewMethodNotFound(sdk.ClientMethodElicitationCreate)
}

func (client) CompleteElicitation(context.Context, sdk.CompleteElicitationNotification) error {
	return sdk.NewMethodNotFound(sdk.ClientMethodElicitationComplete)
}
