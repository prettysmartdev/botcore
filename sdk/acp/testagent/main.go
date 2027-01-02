// Command testagent is a small ACP agent for tests. It calls no model: the
// prompt tells it what to do. It is a stand-in, and says nothing about how real
// agents behave.
//
// It keeps each session as a file with every prompt it got, in the directory
// .testagent of its working directory or the one given with -sessions. With
// -trace it also writes down elsewhere what it was sent, so that a test can count
// prompts when the working directory is gone.
//
// Each line of a prompt's last text block is a command. The blocks before are
// only remembered. Lines that aren't a command are too.
//
//	say TEXT          a message
//	stream N MS TEXT  a message in N pieces, MS milliseconds apart
//	think TEXT        a thought
//	tool TITLE        a tool call that starts and completes
//	plan TEXT         a plan with one entry
//	usage N           N tokens of context used
//	mode ID           a change of mode
//	whichmode         says the mode of the session, with -modes or -offer
//	commands          an update that botcore has no event of its own for
//	ask TITLE         asks for permission, and says what the answer was
//	odd TITLE         does the same, and an option's id has a zero character
//	update JSON       sends an update as it is written here
//	fs                asks the client for a file, and says what it answered
//	write FILE TEXT   writes a file in the working directory
//	cat FILE          says what is in a file, or that it is missing
//	remember TEXT     nothing now; see recall
//	recall            says how many prompts the session has had, whether it was
//	                  seeded, and everything after "remember" in any of them
//	sleep MS          waits
//	hang              says "hanging", waits until the prompt is cancelled, and
//	                  says "stopping"
//	stubborn          says "ignoring you", waits, and ignores a cancel
//	stop REASON       ends the prompt with this stop reason
//	fail TEXT         answers the prompt with an error
//	crash             ends the process at once
//	stderr TEXT       writes to stderr
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	acp "github.com/coder/acp-go-sdk"
)

func main() {
	load := flag.Bool("load", false, "offer session/load")
	resume := flag.Bool("resume", false, "offer session/resume")
	sessions := flag.String("sessions", "", "where to keep sessions")
	auth := flag.Bool("auth", false, "ask for a login until the method \"test\" was used")
	amnesia := flag.Bool("amnesia", false, "accept a session that isn't there, and start it empty")
	version := flag.Int("protocol", acp.ProtocolVersionNumber, "the protocol version to answer with")
	trace := flag.String("trace", "", "a file that gets a line for the start, each prompt and each cancel")
	stay := flag.Bool("stay", false, "don't end when the input closes")
	modes := flag.Bool("modes", false, "offer the modes \"careful\" and \"free\" with session/set_mode. Each opening of a session begins in \"careful\"")
	offer := flag.String("offer", "", "as -modes, with these mode ids, with commas between. Each opening begins in the first")
	stumble := flag.String("stumble", "", "\"refuse:FILE\", \"hang:FILE\" or \"dead:FILE\": the first session/set_mode after a session was resumed or loaded is refused or never answered, and FILE is made. Once FILE is there, it works. With \"dead\", no later one is answered either until the agent starts again")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	a := &agent{load: *load, resume: *resume, dir: *sessions, locked: *auth, amnesia: *amnesia, version: *version, trace: *trace, stumble: *stumble}
	if *modes {
		a.modes = []string{"careful", "free"}
	}
	if *offer != "" {
		a.modes = strings.Split(*offer, ",")
	}
	a.note("start", strconv.Itoa(os.Getpid()))
	a.conn = acp.NewAgentSideConnection(a, os.Stdout, os.Stdin)
	<-a.conn.Done()
	if *stay {
		select {}
	}
}

type agent struct {
	conn    *acp.AgentSideConnection
	load    bool
	resume  bool
	dir     string
	locked  bool
	amnesia bool
	version int
	trace   string
	modes   []string // the modes that it offers, if any
	stumble string
	again   bool              // the session was resumed or loaded
	deaf    atomic.Bool       // answers no session/set_mode any more
	mode    acp.SessionModeId // of the one session there is, with modes

	cwd string // of the one session there is
}

var _ acp.Agent = (*agent)(nil)
var _ acp.AgentLoader = (*agent)(nil)

func (a *agent) Initialize(context.Context, acp.InitializeRequest) (acp.InitializeResponse, error) {
	r := acp.InitializeResponse{
		ProtocolVersion:   acp.ProtocolVersion(a.version),
		AgentInfo:         &acp.Implementation{Name: "testagent", Version: "1"},
		AgentCapabilities: acp.AgentCapabilities{LoadSession: a.load},
		AuthMethods:       []acp.AuthMethod{},
	}
	if a.resume {
		r.AgentCapabilities.SessionCapabilities.Resume = &acp.SessionResumeCapabilities{}
	}
	return r, nil
}

func (a *agent) Authenticate(_ context.Context, p acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	if p.MethodId != "test" {
		return acp.AuthenticateResponse{}, acp.NewInvalidParams("no such method")
	}
	a.locked = false
	return acp.AuthenticateResponse{}, nil
}

func (a *agent) file(id acp.SessionId) string {
	dir := a.dir
	if dir == "" {
		dir = filepath.Join(a.cwd, ".testagent")
	}
	return filepath.Join(dir, filepath.Base(string(id))+".json")
}

func (a *agent) read(id acp.SessionId) (prompts [][]string, err error) {
	raw, err := os.ReadFile(a.file(id))
	if err != nil {
		return nil, err
	}
	return prompts, json.Unmarshal(raw, &prompts)
}

func (a *agent) save(id acp.SessionId, prompts [][]string) error {
	raw, err := json.Marshal(prompts)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(a.file(id)), 0o700); err != nil {
		return err
	}
	return os.WriteFile(a.file(id), raw, 0o600)
}

func (a *agent) NewSession(_ context.Context, p acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	if a.locked {
		return acp.NewSessionResponse{}, acp.NewAuthRequired(nil)
	}
	a.cwd = p.Cwd
	id := acp.SessionId("s-" + rand.Text()[:8])
	return acp.NewSessionResponse{SessionId: id, Modes: a.opened()}, a.save(id, [][]string{})
}

// opened is what the agent says about its modes when a session opens. The session
// then begins in the first one again, whatever it was set to before.
func (a *agent) opened() *acp.SessionModeState {
	if len(a.modes) == 0 {
		return nil
	}
	a.mode = acp.SessionModeId(a.modes[0])
	state := &acp.SessionModeState{CurrentModeId: a.mode}
	for _, id := range a.modes {
		state.AvailableModes = append(state.AvailableModes, acp.SessionMode{Id: acp.SessionModeId(id), Name: id})
	}
	return state
}

func (a *agent) open(id acp.SessionId, cwd string) ([][]string, error) {
	a.cwd = cwd
	prompts, err := a.read(id)
	if err != nil && a.amnesia {
		return nil, a.save(id, [][]string{})
	}
	if err != nil {
		return nil, acp.NewInvalidParams(map[string]string{"no such session": string(id)})
	}
	return prompts, nil
}

func (a *agent) ResumeSession(_ context.Context, p acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	_, err := a.open(p.SessionId, p.Cwd)
	a.again = err == nil
	return acp.ResumeSessionResponse{Modes: a.opened()}, err
}

func (a *agent) LoadSession(ctx context.Context, p acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	prompts, err := a.open(p.SessionId, p.Cwd)
	if err != nil {
		return acp.LoadSessionResponse{}, err
	}
	for _, blocks := range prompts {
		for _, b := range blocks {
			a.send(ctx, p.SessionId, acp.UpdateUserMessageText(b))
		}
		a.send(ctx, p.SessionId, acp.UpdateAgentMessageText("replayed answer"))
	}
	a.again = true
	return acp.LoadSessionResponse{Modes: a.opened()}, nil
}

func (a *agent) send(ctx context.Context, id acp.SessionId, u acp.SessionUpdate) {
	_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{SessionId: id, Update: u})
}

func (a *agent) Prompt(ctx context.Context, p acp.PromptRequest) (acp.PromptResponse, error) {
	prompts, err := a.read(p.SessionId)
	if err != nil {
		return acp.PromptResponse{}, err
	}
	var blocks []string
	for _, b := range p.Prompt {
		if b.Text != nil {
			blocks = append(blocks, b.Text.Text)
		}
	}
	if len(blocks) > 0 {
		a.note("prompt", blocks[len(blocks)-1])
	}
	prompts = append(prompts, blocks)
	if err := a.save(p.SessionId, prompts); err != nil {
		return acp.PromptResponse{}, err
	}
	if len(blocks) == 0 {
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	for i, line := range strings.Split(blocks[len(blocks)-1], "\n") {
		stop, err := a.do(ctx, p.SessionId, prompts, i, line)
		if ctx.Err() != nil {
			return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
		}
		if err != nil {
			return acp.PromptResponse{}, err
		}
		if stop != "" {
			return acp.PromptResponse{StopReason: stop}, nil
		}
	}
	return acp.PromptResponse{
		StopReason: acp.StopReasonEndTurn,
		Usage:      &acp.Usage{InputTokens: 1, OutputTokens: 2, TotalTokens: 3},
	}, nil
}

var fact = regexp.MustCompile(`(?m)^remember (.*)$`)

func (a *agent) do(ctx context.Context, id acp.SessionId, prompts [][]string, n int, line string) (acp.StopReason, error) {
	command, rest, _ := strings.Cut(line, " ")
	// Every message gets an id of its own, so that two in a row stay two.
	message := acp.MessageId(fmt.Sprintf("m-%d-%d", len(prompts), n))
	say := func(text string) {
		u := acp.UpdateAgentMessageText(text)
		u.AgentMessageChunk.MessageId = &message
		a.send(ctx, id, u)
	}
	call := acp.ToolCallId(fmt.Sprintf("t-%d-%d", len(prompts), n))

	switch command {
	case "say":
		say(rest)
	case "stream":
		f := strings.SplitN(rest, " ", 3)
		if len(f) < 3 {
			return "", acp.NewInvalidParams("stream N MS TEXT")
		}
		count, _ := strconv.Atoi(f[0])
		ms, _ := strconv.Atoi(f[1])
		for i := range count {
			say(fmt.Sprintf("%s%d ", f[2], i+1))
			sleep(ctx, ms)
		}
	case "think":
		a.send(ctx, id, acp.UpdateAgentThoughtText(rest))
	case "tool":
		a.send(ctx, id, acp.StartToolCall(call, rest, acp.WithStartKind(acp.ToolKindExecute),
			acp.WithStartStatus(acp.ToolCallStatusInProgress), acp.WithStartRawInput(map[string]string{"arg": rest})))
		a.send(ctx, id, acp.UpdateToolCall(call, acp.WithUpdateStatus(acp.ToolCallStatusCompleted),
			acp.WithUpdateRawOutput("did "+rest+" \x00")))
	case "plan":
		a.send(ctx, id, acp.UpdatePlan(acp.PlanEntry{Content: rest, Priority: acp.PlanEntryPriorityHigh, Status: acp.PlanEntryStatusPending}))
	case "usage":
		used, _ := strconv.ParseInt(rest, 10, 64)
		a.send(ctx, id, acp.SessionUpdate{UsageUpdate: &acp.SessionUsageUpdate{Used: used, Size: 1000}})
	case "mode":
		a.send(ctx, id, acp.SessionUpdate{CurrentModeUpdate: &acp.SessionCurrentModeUpdate{CurrentModeId: acp.SessionModeId(rest)}})
	case "whichmode":
		say("mode: " + string(a.mode))
	case "commands":
		a.send(ctx, id, acp.SessionUpdate{AvailableCommandsUpdate: &acp.SessionAvailableCommandsUpdate{AvailableCommands: []acp.AvailableCommand{}}})
	case "update":
		// Past the library, which would refuse to send what is wrong.
		fmt.Printf(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":%q,"update":%s}}`+"\n", id, rest)
	case "ask", "odd":
		yes := acp.PermissionOptionId("yes")
		if command == "odd" {
			yes += "\x00"
		}
		a.send(ctx, id, acp.StartToolCall(call, rest, acp.WithStartStatus(acp.ToolCallStatusPending)))
		// A client has to answer this after a cancel too, so wait for it.
		r, err := a.conn.RequestPermission(context.WithoutCancel(ctx), acp.RequestPermissionRequest{
			SessionId: id,
			ToolCall:  acp.ToolCallUpdate{ToolCallId: call},
			Options: []acp.PermissionOption{
				{OptionId: yes, Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce},
				{OptionId: "no", Name: "Reject", Kind: acp.PermissionOptionKindRejectOnce},
			},
		})
		switch {
		case err != nil:
			say("permission failed: " + err.Error())
		case r.Outcome.Selected != nil:
			say("permission: " + string(r.Outcome.Selected.OptionId))
		default:
			a.note("permission cancelled", rest)
			return acp.StopReasonCancelled, nil
		}
	case "fs":
		_, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{SessionId: id, Path: "/etc/hostname"})
		say(fmt.Sprint("fs: ", err))
	case "write":
		name, text, _ := strings.Cut(rest, " ")
		return "", os.WriteFile(filepath.Join(a.cwd, filepath.Base(name)), []byte(text), 0o600)
	case "cat":
		raw, err := os.ReadFile(filepath.Join(a.cwd, filepath.Base(rest)))
		if err != nil {
			say(rest + " is missing")
		} else {
			say(rest + ": " + string(raw))
		}
	case "recall":
		seeded, facts := false, []string{}
		for _, blocks := range prompts {
			for _, b := range blocks {
				seeded = seeded || strings.Contains(b, "<transcript>")
				for _, m := range fact.FindAllStringSubmatch(b, -1) {
					facts = append(facts, m[1])
				}
			}
		}
		say(fmt.Sprintf("prompts %d, seeded %t, facts [%s]", len(prompts), seeded, strings.Join(facts, "; ")))
	case "sleep":
		ms, _ := strconv.Atoi(rest)
		sleep(ctx, ms)
	case "hang":
		say("hanging")
		<-ctx.Done()
		// The protocol lets an agent finish its reports after a cancel.
		a.send(context.WithoutCancel(ctx), id, acp.UpdateAgentMessageText("stopping"))
	case "stubborn":
		say("ignoring you")
		select {}
	case "stop":
		return acp.StopReason(rest), nil
	case "fail":
		return "", acp.NewInternalError(map[string]string{"details": rest})
	case "crash":
		os.Exit(3)
	case "stderr":
		fmt.Fprintln(os.Stderr, rest)
	}
	return "", nil
}

func sleep(ctx context.Context, ms int) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Duration(ms) * time.Millisecond):
	}
}

func (a *agent) Cancel(context.Context, acp.CancelNotification) error {
	a.note("cancel", "")
	return nil
}

// note adds a line to the trace. It opens the file each time, so that what is
// written survives a crash.
func (a *agent) note(what, text string) {
	if a.trace == "" {
		return
	}
	f, err := os.OpenFile(a.trace, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "%s %q\n", what, text)
}

func (a *agent) Logout(context.Context, acp.LogoutRequest) (r acp.LogoutResponse, err error) {
	return r, errUnsupported
}

func (a *agent) CloseSession(context.Context, acp.CloseSessionRequest) (r acp.CloseSessionResponse, err error) {
	return r, errUnsupported
}

func (a *agent) DeleteSession(context.Context, acp.DeleteSessionRequest) (r acp.DeleteSessionResponse, err error) {
	return r, errUnsupported
}

func (a *agent) ListSessions(context.Context, acp.ListSessionsRequest) (r acp.ListSessionsResponse, err error) {
	return r, errUnsupported
}

func (a *agent) SetSessionConfigOption(context.Context, acp.SetSessionConfigOptionRequest) (r acp.SetSessionConfigOptionResponse, err error) {
	return r, errUnsupported
}

func (a *agent) SetSessionMode(_ context.Context, p acp.SetSessionModeRequest) (r acp.SetSessionModeResponse, err error) {
	if len(a.modes) == 0 {
		return r, errUnsupported
	}
	if how, file, _ := strings.Cut(a.stumble, ":"); a.again && file != "" {
		if _, err := os.Stat(file); err != nil {
			if err := os.WriteFile(file, nil, 0o600); err != nil {
				return r, err
			}
			if how == "dead" {
				a.deaf.Store(true)
			}
			if how != "refuse" {
				select {}
			}
			return r, errors.New("the mode can't be set now")
		}
		if a.deaf.Load() {
			select {}
		}
	}
	if !slices.Contains(a.modes, string(p.ModeId)) {
		return r, acp.NewInvalidParams(map[string]string{"no such mode": string(p.ModeId)})
	}
	a.mode = p.ModeId
	return r, nil
}

var errUnsupported = errors.New("not supported by the test agent")
