package daemon_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/internal/daemon"
	"github.com/prettysmartdev/botcore/awman/internal/daemon/daemontest"
)

const repo = "https://example.com/app.git"

// serve puts a handler behind a socket and returns a client for it.
func serve(t *testing.T, h http.HandlerFunc) *daemon.Client {
	t.Helper()
	dir, err := os.MkdirTemp("", "aw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	l, err := net.Listen("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	s := &http.Server{Handler: h}
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() { _ = s.Close() })
	c, err := daemon.Dial(l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

// recorded answers everything with a file of testdata.
func recorded(t *testing.T, file string) *daemon.Client {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", file))
	if err != nil {
		t.Fatal(err)
	}
	return serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(data) })
}

func wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("waited too long for: %s", what)
		}
	}
}

// events collects a command's events until the sequence ends.
func events(ctx context.Context, c daemon.API, id, after string) (out []daemon.Event, err error) {
	for e, err := range c.Events(ctx, id, after) {
		if err != nil {
			return out, err
		}
		out = append(out, e)
	}
	return out, nil
}

func session(t *testing.T, c daemon.API) string {
	t.Helper()
	s, err := c.CreateSession(t.Context(), "session-"+t.Name(), daemon.NewSession{Repo: repo, Branch: "b", Push: true})
	if err != nil {
		t.Fatal(err)
	}
	return s.ID
}

func TestRecordedStatus(t *testing.T) {
	s, err := recorded(t, "status.json").Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// The daemon runs 8 jobs in all, and only 2 of them for the worker API. It is
	// one that had no leases yet, and nothing else is missing.
	if s.Version != "0.15.3" || s.MaxJobs != 2 || s.Leases || !slices.Equal(s.Missing(), []string{"session_leases"}) {
		t.Errorf("got %+v, missing %v", s, s.Missing())
	}
}

func TestRecordedSessions(t *testing.T) {
	got, err := recorded(t, "sessions.json").Sessions(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := got[0]
	if len(got) != 2 || s.ID != "ses_35e833f6253b4d29bc660befc374421c" || !s.Closing || s.Setup != daemon.SetupFailed ||
		s.SetupStage != daemon.StageReady || !strings.HasPrefix(s.SetupError, "Base image: ") || s.Labels["botcore/thread"] != "t1" {
		t.Errorf("got %+v", got)
	}
}

func TestRecordedCommands(t *testing.T) {
	const conversation = "11111111-2222-3333-4444-555555555555"
	const lost = "awman stopped while this execution was running; it was finalized without replay (use an explicit native resume to continue)"
	for file, want := range map[string]struct {
		status string
		result daemon.Result
	}{
		"command_done.json": {daemon.Done, daemon.Result{
			Message: "all done", Conversation: conversation, Sandbox: daemon.SandboxGone,
		}},
		"command_pushed.json": {daemon.Done, daemon.Result{
			Message: "all done", Conversation: conversation, Sandbox: daemon.SandboxGone,
			Pushed: true, PushTried: true, Commit: "9f2c1d5e7a3b4c6d8e0f1a2b3c4d5e6f7a8b9c0d",
		}},
		"command_cancelled.json": {daemon.Cancelled, daemon.Result{
			FailureStage: "step", FailureCode: "cancelled", FailureMessage: "cancelled", ExitCode: 130, Conversation: conversation, Sandbox: daemon.SandboxGone,
		}},
		"command_failed.json": {daemon.Failed, daemon.Result{
			FailureStage: "step", FailureCode: "agent_turn_failed", FailureMessage: "agent_turn_failed: the agent exited with status 137",
			ExitCode: 1, Conversation: conversation, Sandbox: daemon.SandboxGone,
		}},
		"command_lost.json": {daemon.Failed, daemon.Result{
			FailureStage: "step", FailureCode: "execution_lost", FailureMessage: lost, ExitCode: 1, Sandbox: daemon.SandboxLeft,
		}},
	} {
		t.Run(file, func(t *testing.T) {
			c, err := recorded(t, file).Command(t.Context(), "x")
			if err != nil {
				t.Fatal(err)
			}
			if c.Status != want.status || c.Attempt != 1 || !strings.HasPrefix(c.ID, "cmd_") || !strings.HasPrefix(c.Session, "ses_") {
				t.Errorf("got %+v", c)
			}
			if c.Result == nil || *c.Result != want.result {
				t.Errorf("got  %+v\nwant %+v", c.Result, want.result)
			}
		})
	}
}

// Whatever awman leaves out, a sandbox only counts as gone if awman says so.
func TestCommandShapes(t *testing.T) {
	left := &daemon.Result{Sandbox: daemon.SandboxLeft}
	for _, tc := range []struct {
		name, body string
		want       daemon.Command
	}{
		{"older names", `{"command_id":"c","session_id":"s","status":"pending"}`,
			daemon.Command{ID: "c", Session: "s", Status: daemon.Queued, Attempt: 1}},
		{"running", `{"id":"c","status":"running","attempt":2,"result":{"final_message":"x"}}`,
			daemon.Command{ID: "c", Status: daemon.Running, Attempt: 2}},
		{"no result", `{"id":"c","status":"done","attempt":1}`,
			daemon.Command{ID: "c", Status: daemon.Done, Attempt: 1, Result: left}},
		{"no automation", `{"id":"c","status":"done","result":{"exit_code":0}}`,
			daemon.Command{ID: "c", Status: daemon.Done, Attempt: 1, Result: left}},
		{"cleanup failed", `{"id":"c","status":"done","result":{"automation":{"cleanup_status":"failed","native_session_id":null}}}`,
			daemon.Command{ID: "c", Status: daemon.Done, Attempt: 1, Result: left}},
		{"nothing pushed", `{"id":"c","status":"done","result":{"pushed":null,"git":{"head_sha":"abc"}}}`,
			daemon.Command{ID: "c", Status: daemon.Done, Attempt: 1, Result: &daemon.Result{PushTried: true, Sandbox: daemon.SandboxLeft}}},
		{"no word on the push", `{"id":"c","status":"done","result":{"automation":{"cleanup_status":"complete"},"exit_code":0,"outcome":"done"}}`,
			daemon.Command{ID: "c", Status: daemon.Done, Attempt: 1, Result: &daemon.Result{Sandbox: daemon.SandboxGone}}},
		{"exit code", `{"id":"c","status":"error","result":{"exit_code":137,"failure":{"code":"step_failed","message":"Command exited with code 137"}}}`,
			daemon.Command{ID: "c", Status: daemon.Failed, Attempt: 1, Result: &daemon.Result{
				FailureCode: "step_failed", FailureMessage: "Command exited with code 137", ExitCode: 137, Sandbox: daemon.SandboxLeft}}},
		{"only an error", `{"id":"c","status":"error","result":{"error":"no"}}`,
			daemon.Command{ID: "c", Status: daemon.Failed, Attempt: 1, Result: &daemon.Result{FailureMessage: "no", Sandbox: daemon.SandboxLeft}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.body) }).Command(t.Context(), "c")
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %+v, %v", got, err)
			}
		})
	}
}

func TestRecordedEvents(t *testing.T) {
	got, err := events(t.Context(), recorded(t, "events.sse"), "x", "")
	if err != nil {
		t.Fatal(err)
	}
	want := []daemon.Event{
		{Cursor: "1:9", Attempt: 1, Kind: daemon.EventActivity, Activity: daemon.ActivityMessage, Text: "working"},
		{Cursor: "1:10", Attempt: 1, Kind: daemon.EventActivity, Activity: daemon.ActivityToolUse, Text: "Bash: ls"},
		{Cursor: "1:11", Attempt: 1, Kind: daemon.EventOutput, Text: "all done"},
		{Cursor: "1:12", Attempt: 1, Kind: daemon.EventConversation, Text: "11111111-2222-3333-4444-555555555555"},
		{Cursor: "1:18", Attempt: 1, Kind: daemon.EventDone},
	}
	if !slices.Equal(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

func TestStreams(t *testing.T) {
	const line = "id: 2:4\nevent: stderr_line\ndata: {\"attempt\":2,\"payload\":{\"type\":\"stderr_line\",\"data\":\"a\"}}\n\n"
	first := daemon.Event{Cursor: "2:4", Attempt: 2, Kind: daemon.EventOutput, Text: "a", Stderr: true}
	const done = "event: done\ndata: {\"attempt\":2,\"payload\":{\"type\":\"done\"}}\n\n"
	for _, tc := range []struct {
		name, body, code, fails string
		want                    []daemon.Event
	}{
		{"done without an id", line + done, "", "", []daemon.Event{first, {Cursor: "2:4", Attempt: 2, Kind: daemon.EventDone}}},
		{"carriage returns and comments", ": keepalive\r\n\r\n" + strings.ReplaceAll(line, "\n", "\r\n") + ":\n\n" + done, "", "",
			[]daemon.Event{first, {Cursor: "2:4", Attempt: 2, Kind: daemon.EventDone}}},
		{"data on two lines", "id: 1:0\nevent: done\ndata: {\"attempt\":1,\ndata: \"payload\":{}}\n\n", "", "",
			[]daemon.Event{{Cursor: "1:0", Attempt: 1, Kind: daemon.EventDone}}},
		{"nothing is read after done", line + done + line, "", "", []daemon.Event{first, {Cursor: "2:4", Attempt: 2, Kind: daemon.EventDone}}},
		{"cut off", line + "id: 2:5\nevent: done\ndata: {}\n", "", "ended before", []daemon.Event{first}},
		{"broken storage", line + "event: operation_error\ndata: {\"code\":\"storage_error\",\"message\":\"m\"}\n\n", "storage_error", "m", []daemon.Event{first}},
		{"not json", "event: stdout_line\ndata: {\n\n", "", "reading one of", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.body) })
			got, err := events(t.Context(), c, "x", "")
			if !slices.Equal(got, tc.want) {
				t.Errorf("got %+v", got)
			}
			if (err == nil) != (tc.fails == "") || err != nil && !strings.Contains(err.Error(), tc.fails) || daemon.Code(err) != tc.code {
				t.Errorf("the error is %v", err)
			}
		})
	}
}

func TestDiscovery(t *testing.T) {
	d := daemontest.Start(t)
	address := func(kind, path string) string {
		b, _ := json.Marshal(map[string]any{"transport": map[string]string{"kind": kind, "address": path}})
		return string(b)
	}
	write := func(t *testing.T, home, text string) {
		t.Helper()
		dir := filepath.Join(home, "data", "daemon")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "server.json"), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	good := address("unix_socket", d.Socket())
	for _, tc := range []struct {
		name, file, text string
		env              map[string]string
		fails            string
	}{
		{"AWMAN_HOME", "a", good, map[string]string{"AWMAN_HOME": "a", "XDG_DATA_HOME": "b"}, ""},
		{"XDG_DATA_HOME", "b/awman", good, map[string]string{"AWMAN_HOME": " ", "XDG_DATA_HOME": "b"}, ""},
		{"HOME", ".awman", good, nil, ""},
		{"no daemon", "", "", nil, "is the awman daemon running?"},
		{"a named pipe", ".awman", address("named_pipe", "x"), nil, `"named_pipe"`},
		{"no address", ".awman", address("unix_socket", ""), nil, "names no socket"},
		{"not json", ".awman", "{", nil, "not what awman writes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			for _, k := range []string{"AWMAN_HOME", "XDG_DATA_HOME"} {
				v := tc.env[k]
				if strings.TrimSpace(v) != "" {
					v = filepath.Join(home, v)
				}
				t.Setenv(k, v)
			}
			if tc.text != "" {
				write(t, filepath.Join(home, tc.file), tc.text)
			}
			c, err := daemon.Dial("")
			if tc.fails != "" {
				if err == nil || !strings.Contains(err.Error(), tc.fails) {
					t.Fatalf("got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if _, err := c.Status(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}

	// The daemon can come back at another address.
	t.Run("moved", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("AWMAN_HOME", home)
		write(t, home, address("unix_socket", filepath.Join(home, "gone")))
		c, err := daemon.Dial("")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if _, err := c.Status(t.Context()); err == nil {
			t.Fatal("a daemon that isn't there answered")
		}
		write(t, home, good)
		if _, err := c.Status(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestStatus(t *testing.T) {
	d := daemontest.Start(t)
	d.MaxJobs(3)
	s, err := d.Client().Status(t.Context())
	if err != nil || s.Version != daemontest.Version || s.MaxJobs != 3 || len(s.Missing()) != 0 {
		t.Errorf("got %+v, %v", s, err)
	}
}

func TestSessions(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	fail := make(chan struct{})
	d.Setup(func(ctx context.Context, s daemontest.Session) error {
		if s.Branch == "bad" {
			<-fail
			return errors.New("no such repository")
		}
		return nil
	})
	n := daemon.NewSession{Repo: repo, Branch: "bad", Base: "main", Push: true, Labels: map[string]string{"botcore/thread": "1", "botcore/x": "a=b"}}
	first, err := c.CreateSession(t.Context(), "k", n)
	if err != nil || first.ID == "" || first.Setup == daemon.SetupReady || first.Closing || !maps.Equal(first.Labels, n.Labels) {
		t.Fatalf("got %+v, %v", first, err)
	}
	if got := d.Sessions()[0]; got.Base != "main" || !got.Push || got.Repo != repo {
		t.Errorf("awman got %+v", got)
	}
	close(fail)
	wait(t, "the setup to fail", func() bool {
		s, err := c.Session(t.Context(), first.ID)
		return err == nil && s.Setup == daemon.SetupFailed && s.SetupError == "no such repository"
	})

	// The same key gives the same session, as it was then.
	again, err := c.CreateSession(t.Context(), "k", n)
	if err != nil || !reflect.DeepEqual(again, first) {
		t.Errorf("got %+v, %v", again, err)
	}
	n.Branch = "good"
	if _, err := c.CreateSession(t.Context(), "k", n); daemon.Code(err) != "idempotency_conflict" {
		t.Errorf("another request with the key: %v", err)
	}
	n.Labels = map[string]string{"botcore/thread": "1"}
	second, err := c.CreateSession(t.Context(), "k2", n)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		labels map[string]string
		want   []string
	}{
		{nil, []string{first.ID, second.ID}},
		{map[string]string{"botcore/thread": "1"}, []string{first.ID, second.ID}},
		{map[string]string{"botcore/thread": "1", "botcore/x": "a=b"}, []string{first.ID}},
		{map[string]string{"botcore/thread": "2"}, nil},
	} {
		if got := ids(t, c, tc.labels); !slices.Equal(got, tc.want) {
			t.Errorf("with %v: %v", tc.labels, got)
		}
	}

	for range 2 {
		if err := c.CloseSession(t.Context(), first.ID, daemon.NoLease); err != nil {
			t.Errorf("closing: %v", err)
		}
	}
	if err := c.CloseSession(t.Context(), "ses_none", daemon.NoLease); err != nil {
		t.Errorf("closing one that isn't there: %v", err)
	}
	if s, err := c.Session(t.Context(), first.ID); err != nil || !s.Closing {
		t.Errorf("after the close: %+v, %v", s, err)
	}
	if got := ids(t, c, nil); !slices.Equal(got, []string{second.ID}) {
		t.Errorf("after the close: %v", got)
	}
	if _, err := c.Session(t.Context(), "ses_none"); !daemon.NotFound(err) || daemon.Code(err) != "session_not_found" {
		t.Errorf("one that isn't there: %v", err)
	}
}

func ids(t *testing.T, c daemon.API, labels map[string]string) (out []string) {
	t.Helper()
	list, err := c.Sessions(t.Context(), labels)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range list {
		out = append(out, s.ID)
	}
	return out
}

// A list goes over all its pages, and starts again if awman refuses a cursor.
func TestPages(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	const n = 501
	for i := range n {
		if _, err := c.CreateSession(t.Context(), strconv.Itoa(i), daemon.NewSession{Repo: repo, Branch: "b"}); err != nil {
			t.Fatal(err)
		}
	}
	got := ids(t, c, nil)
	if slices.Sort(got); len(slices.Compact(got)) != n {
		t.Errorf("%d of %d sessions", len(got), n)
	}

	refused := 0
	moving := serve(t, func(w http.ResponseWriter, r *http.Request) {
		switch q := r.URL.Query(); {
		case !q.Has("cursor"):
			_, _ = io.WriteString(w, `{"items":[{"id":"a"}],"next_cursor":"x"}`)
		case refused == 0:
			refused++
			w.WriteHeader(400)
			_, _ = io.WriteString(w, `{"error":"invalid cursor","code":"invalid_request"}`)
		default:
			_, _ = io.WriteString(w, `{"items":[{"id":"b"}],"next_cursor":null}`)
		}
	})
	if got := ids(t, moving, nil); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("after a refused cursor: %v", got)
	}

	endless := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"items":[],"next_cursor":"x"}`)
	})
	if _, err := endless.Sessions(t.Context(), nil); err == nil {
		t.Error("a list without an end was read")
	}
}

func TestSubmit(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	d.Agent(func(_ context.Context, r *daemontest.Run) error {
		r.Conversation("c1")
		r.Message("did " + r.Prompt)
		r.Commit("abc")
		return nil
	})
	s := session(t, c)
	run := func(key, prompt, resume string) daemon.Command {
		t.Helper()
		cmd, err := c.Submit(t.Context(), key, daemon.NewCommand{
			Session: s, Agent: "claude", Model: "m", Prompt: prompt, Profile: "p", Resume: resume,
			Labels: map[string]string{"botcore/turn": "1"}, Traceparent: "00-1-2-01",
		})
		if err != nil {
			t.Fatal(err)
		}
		if cmd.Status != daemon.Queued || cmd.Attempt != 1 || cmd.Session != s || cmd.Result != nil {
			t.Errorf("got %+v", cmd)
		}
		return cmd
	}
	prompts := []string{"--yolo", "--", "-h\nmore", "--agent=codex --", "-", "--model=x and more", "=", "plain \"text\" \u00e4"}
	for i, p := range prompts {
		resume := ""
		if i > 0 {
			resume = "c1"
		}
		key := "key-" + strconv.Itoa(i)
		cmd := run(key, p, resume)
		if again := run(key, p, resume); again.ID != cmd.ID {
			t.Error("a key started two commands")
		}
		if _, err := events(t.Context(), c, cmd.ID, ""); err != nil {
			t.Fatal(err)
		}
		got, err := c.Command(t.Context(), cmd.ID)
		want := daemon.Result{Message: "did " + literal(p), Pushed: true, PushTried: true, Commit: "abc", Conversation: "c1", Sandbox: daemon.SandboxGone}
		if err != nil || got.Status != daemon.Done || *got.Result != want {
			t.Errorf("%q ended as %+v, %+v, %v", p, got, got.Result, err)
		}
	}
	all := d.Commands()
	if len(all) != len(prompts) {
		t.Fatalf("%d commands", len(all))
	}
	for i, got := range all {
		if got.Prompt != literal(prompts[i]) || got.Agent != "claude" || got.Model != "m" || got.Profile != "p" ||
			got.Header.Get("Traceparent") != "00-1-2-01" || got.Key != "key-"+strconv.Itoa(i) || got.Labels["botcore/turn"] != "1" || got.Starts != 1 {
			t.Errorf("awman got %+v", got)
		}
	}
}

// literal is a prompt as awman gets it.
func literal(prompt string) string {
	if strings.HasPrefix(prompt, "-") {
		return "\n" + prompt
	}
	return prompt
}

func TestArguments(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    daemon.NewCommand
		want []string
	}{
		{"all", daemon.NewCommand{Agent: "a", Model: "-m", Profile: "p", Resume: "-r", Prompt: "--yolo"},
			[]string{"--agent=a", "--model=-m", "--settings-profile=p", "--automation=require_full", "--agent-session=-r", "--", "\n--yolo"}},
		{"no profile", daemon.NewCommand{Agent: "a", Prompt: "x"}, []string{"--agent=a", "--", "x"}},
		{"yolo", daemon.NewCommand{Agent: "a", Profile: "p", Prompt: "x", Yolo: true},
			[]string{"--agent=a", "--settings-profile=p", "--automation=require_full", "--yolo", "--", "x"}},
		{"plain", daemon.NewCommand{Agent: "aw", Profile: "p", Prompt: "x", Plain: true},
			[]string{"--agent=aw", "--settings-profile=p", "--", "x"}},
		{"secrets", daemon.NewCommand{Agent: "a", Prompt: "x", Secrets: map[string]daemon.Secret{"B": "hush", "A": "hush"}},
			[]string{"--agent=a", "--overlay=env(A)", "--overlay=env(B)", "--", "x"}},
	} {
		if got := daemon.Arguments(tc.n); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %q", tc.name, got)
		}
	}
}

func TestSubmitRefuses(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	d.Setup(func(ctx context.Context, _ daemontest.Session) error { <-ctx.Done(); return nil })
	s := session(t, c)
	n := daemon.NewCommand{Session: s, Agent: "claude", Profile: "p", Prompt: strings.Repeat("x", daemon.MaxPrompt+1)}
	if _, err := c.Submit(t.Context(), "k", n); !errors.Is(err, daemon.ErrPromptTooLong) || strings.Contains(err.Error(), "xx") {
		t.Errorf("a long prompt: %v", err)
	}
	n.Prompt = n.Prompt[1:]
	if _, err := c.Submit(t.Context(), "", n); err == nil {
		t.Error("a command without a key was accepted")
	}
	if _, err := c.CreateSession(t.Context(), "", daemon.NewSession{Repo: repo}); err == nil {
		t.Error("a session without a key was accepted")
	}
	_, err := c.Submit(t.Context(), "k", n)
	var e *daemon.Error
	if !errors.As(err, &e) || e.HTTP != 409 || e.Code != "session_not_ready" || e.Message != "session is not ready" {
		t.Errorf("before the session is ready: %v", err)
	}
	if len(d.Commands()) != 0 {
		t.Error("awman has a command")
	}
}

func TestUnfinishedAndCancel(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	d.Agent(func(ctx context.Context, _ *daemontest.Run) error { <-ctx.Done(); return ctx.Err() })
	s, other := session(t, c), ""
	if o, err := c.CreateSession(t.Context(), "other", daemon.NewSession{Repo: repo}); err != nil {
		t.Fatal(err)
	} else {
		other = o.ID
	}
	submit := func(session string) string {
		cmd, err := c.Submit(t.Context(), strconv.Itoa(len(d.Commands())), daemon.NewCommand{Session: session, Agent: "claude", Profile: "p", Prompt: "x"})
		if err != nil {
			t.Fatal(err)
		}
		return cmd.ID
	}
	running, queued := submit(s), submit(s)
	submit(other)
	unfinished := func() map[string]string {
		list, err := c.Unfinished(t.Context(), s)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, c := range list {
			out[c.ID] = c.Status
		}
		return out
	}
	if got := unfinished(); !maps.Equal(got, map[string]string{running: daemon.Running, queued: daemon.Queued}) {
		t.Errorf("got %v", got)
	}
	for _, id := range []string{queued, running, queued} {
		if err := c.Cancel(t.Context(), id); err != nil {
			t.Error(err)
		}
	}
	wait(t, "the end of both", func() bool { return len(unfinished()) == 0 })
	if err := c.Cancel(t.Context(), "cmd_none"); !daemon.NotFound(err) {
		t.Errorf("one that isn't there: %v", err)
	}
	for name, err := range map[string]error{
		"cancel": c.Cancel(t.Context(), ""), "close": c.CloseSession(t.Context(), "", daemon.NoLease),
	} {
		if err == nil {
			t.Errorf("%s worked without an id", name)
		}
	}
	if _, err := c.Unfinished(t.Context(), ""); err == nil {
		t.Error("the commands of no session")
	}
}

// A reader that comes back with its cursor misses nothing and sees nothing
// twice, also if a line is far longer than any buffer.
func TestEventsFromACursor(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	long := strings.Repeat("0123456789", 300_000)
	more := make(chan struct{})
	d.Agent(func(_ context.Context, r *daemontest.Run) error {
		r.Output("one")
		r.Activity(daemon.ActivityToolUse, "Bash: ls")
		<-more
		r.Output(long)
		r.Stderr("three")
		r.Conversation("c1")
		return nil
	})
	cmd, err := c.Submit(t.Context(), "k", daemon.NewCommand{Session: session(t, c), Agent: "claude", Profile: "p", Prompt: "x"})
	if err != nil {
		t.Fatal(err)
	}
	var got []daemon.Event
	for e, err := range c.Events(t.Context(), cmd.ID, "") {
		if err != nil {
			t.Fatal(err)
		}
		if got = append(got, e); len(got) == 2 {
			break
		}
	}
	close(more)
	rest, err := events(t.Context(), c, cmd.ID, got[1].Cursor)
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, rest...)
	want := []daemon.Event{
		{Kind: daemon.EventOutput, Text: "one"},
		{Kind: daemon.EventActivity, Activity: daemon.ActivityToolUse, Text: "Bash: ls"},
		{Kind: daemon.EventOutput, Text: long},
		{Kind: daemon.EventOutput, Text: "three", Stderr: true},
		{Kind: daemon.EventConversation, Text: "c1"},
		{Kind: daemon.EventDone},
	}
	if len(got) != len(want) {
		t.Fatalf("%d events", len(got))
	}
	for i, e := range got {
		if !strings.HasPrefix(e.Cursor, "1:") || e.Attempt != 1 {
			t.Errorf("event %d has the cursor %q and the attempt %d", i, e.Cursor, e.Attempt)
		}
		e.Cursor, e.Attempt = "", 0
		if e != want[i] {
			t.Errorf("event %d is %.200v", i, e)
		}
	}
	// From the last cursor there is only Done.
	last, err := events(t.Context(), c, cmd.ID, got[5].Cursor)
	if err != nil || len(last) != 1 || last[0].Kind != daemon.EventDone {
		t.Errorf("after the end: %+v, %v", last, err)
	}
	if _, err := events(t.Context(), c, cmd.ID, "zz"); daemon.Code(err) != "invalid_request" {
		t.Errorf("a broken cursor: %v", err)
	}
	if _, err := events(t.Context(), c, "cmd_none", ""); !daemon.NotFound(err) {
		t.Errorf("a command that isn't there: %v", err)
	}
}

// The stream breaks when the daemon dies. After the restart, the same cursor
// leads to the end.
func TestEventsOverARestart(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	d.Agent(func(ctx context.Context, r *daemontest.Run) error {
		r.Output("one")
		<-ctx.Done()
		return nil
	})
	cmd, err := c.Submit(t.Context(), "k", daemon.NewCommand{Session: session(t, c), Agent: "claude", Profile: "p", Prompt: "x"})
	if err != nil {
		t.Fatal(err)
	}
	cursor, failed := "", error(nil)
	for e, err := range c.Events(t.Context(), cmd.ID, "") {
		if err != nil {
			failed = err
			break
		}
		cursor = e.Cursor
		d.Kill()
	}
	if cursor == "" || failed == nil || daemon.Code(failed) != "" {
		t.Fatalf("the cursor is %q and the error %v", cursor, failed)
	}
	if _, err := events(t.Context(), c, cmd.ID, cursor); err == nil || daemon.Code(err) != "" {
		t.Fatalf("from a dead daemon: %v", err)
	}
	d.Restart()
	got, err := events(t.Context(), c, cmd.ID, cursor)
	if err != nil || len(got) != 1 || got[0].Kind != daemon.EventDone || got[0].Cursor == cursor {
		t.Fatalf("got %+v, %v", got, err)
	}
	if again, err := c.Submit(t.Context(), "k", daemon.NewCommand{Session: cmd.Session, Agent: "claude", Profile: "p", Prompt: "x"}); err != nil || again.ID != cmd.ID {
		t.Errorf("the key after the restart: %+v, %v", again, err)
	}
}

func TestEventsStopWithTheContext(t *testing.T) {
	d := daemontest.Start(t)
	c := d.Client()
	d.Agent(func(ctx context.Context, _ *daemontest.Run) error { <-ctx.Done(); return nil })
	cmd, err := c.Submit(t.Context(), "k", daemon.NewCommand{Session: session(t, c), Agent: "claude", Profile: "p", Prompt: "x"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := events(ctx, c, cmd.ID, ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("it took %s", took)
	}
}

func TestErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   daemon.Error
	}{
		{"awman's", 404, `{"error":"gone","code":"command_not_found","details":{}}`, daemon.Error{HTTP: 404, Code: "command_not_found", Message: "gone"}},
		{"not json", 502, "<html>secret</html>", daemon.Error{HTTP: 502, Message: "bad gateway"}},
		{"empty", 500, "", daemon.Error{HTTP: 500, Message: "internal server error"}},
		{"a redirect", 302, "", daemon.Error{HTTP: 302, Message: "found"}},
		{"very long", 400, `{"error":"` + strings.Repeat("\u00e4", 5000) + `"}`, daemon.Error{HTTP: 400, Message: strings.Repeat("\u00e4", 2048)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := serve(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			_, err := c.Command(t.Context(), "x")
			var e *daemon.Error
			if !errors.As(err, &e) || *e != tc.want {
				t.Errorf("got %.200v", err)
			}
		})
	}
}

func TestBrokenAnswers(t *testing.T) {
	big := `{"id":"` + strings.Repeat("x", 17<<20) + `"}`
	for name, body := range map[string]string{"not json": "{", "no id": "{}", "too long": big} {
		c := serve(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) })
		if _, err := c.Command(t.Context(), "x"); err == nil || daemon.Code(err) != "" {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A daemon that hangs doesn't hold a caller for ever.
func TestSilence(t *testing.T) {
	hang := make(chan struct{})
	t.Cleanup(func() { close(hang) })
	c := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/events") {
			_, _ = fmt.Fprint(w, ": hello\n\n")
			_ = http.NewResponseController(w).Flush()
		}
		select {
		case <-hang:
		case <-r.Context().Done():
		}
	})
	c.SetLimits(30*time.Millisecond, 30*time.Millisecond)
	if _, err := c.Status(t.Context()); err == nil || !strings.Contains(err.Error(), "did not answer in time") {
		t.Errorf("a call: %v", err)
	}
	if _, err := events(t.Context(), c, "x", ""); err == nil || !strings.Contains(err.Error(), "went silent") {
		t.Errorf("a stream: %v", err)
	}
	c.SetLimits(time.Minute, time.Minute)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if _, err := c.Status(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the caller's deadline: %v", err)
	}
}

// What the caller sent doesn't come back in an error.
func TestErrorsKeepSecrets(t *testing.T) {
	c := serve(t, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
	_, submit := c.Submit(t.Context(), "k", daemon.NewCommand{Session: "s", Prompt: "hush"})
	_, list := c.Sessions(t.Context(), map[string]string{"a/b": "hush"})
	for _, err := range []error{submit, list} {
		if err == nil || strings.Contains(err.Error(), "hush") {
			t.Errorf("got %v", err)
		}
	}
}
