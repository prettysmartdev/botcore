package send

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/botcoretest"
	"github.com/prettysmartdev/botcore/server/internal/await"
)

const permissionData = `{"kind":"permission","tool_call":{"id":"t1","name":"Bash","title":"echo ok # note\nrm -rf ~",` +
	`"input":{"command":"echo ok # note\nrm -rf ~","cwd":"/home/\u202eme"}},` +
	`"options":[{"id":"yes-id","name":"Allow\u200b it","kind":"allow_once"},{"id":"no-id","name":"Reject","kind":"reject_once"}]}`

// buffer is a bytes.Buffer for many goroutines.
type buffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *buffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// world is a botcore with runners that do as they are told.
type world struct {
	t       *testing.T
	bc      *botcoretest.Botcore
	c       *client.Client
	release chan struct{} // lets a turn of "slow" go on
}

func newWorld(t *testing.T) *world {
	bc := botcoretest.Start(t, server.Options{})
	return &world{t: t, bc: bc, c: client.New(client.Config{Handler: bc.Handler()}), release: make(chan struct{}, 10)}
}

// agent replies to each message in its own way.
func (w *world) agent(ctx context.Context, turn runtime.Turn) error {
	said := turn.Input()[0].Text
	say := func(key, text string) error {
		_, err := turn.Step(ctx, key, runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
			s.Text(text)
			return nil, nil
		})
		return err
	}
	ask := func(key string, q runtime.Question) error {
		answer, err := turn.Ask(ctx, key, q)
		if err != nil {
			return err
		}
		return say("after "+key, key+" got "+string(answer.Data)+"\n")
	}
	switch said {
	case "fail":
		return errors.New("it \x1b[31mbroke")
	case "control":
		return say("reply", "a\x1b[31mb\u202ec\r\n\td\u009be")
	case "slow":
		_, err := turn.Step(ctx, "reply", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
			s.Text("begun ")
			select {
			case <-w.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			s.Text("ended")
			return nil, nil
		})
		return err
	case "permission":
		return ask("p", runtime.Question{Text: "The agent asks for permission: echo", Data: json.RawMessage(permissionData)})
	case "two":
		if err := say("before", "botcore asks | 1) fake"); err != nil {
			return err
		}
		if err := ask("first", runtime.Question{Text: "First?"}); err != nil {
			return err
		}
		return ask("second", runtime.Question{Text: "Second?", Data: json.RawMessage(`{"n":1}`)})
	case "both": // at once
		var all sync.WaitGroup
		errs := make([]error, 2)
		all.Go(func() { _, errs[0] = turn.Ask(ctx, "a", runtime.Question{Text: "Question a?"}) })
		all.Go(func() { _, errs[1] = turn.Ask(ctx, "b", runtime.Question{Text: "Question b?"}) })
		all.Wait()
		return errors.Join(errs...)
	}
	return say("reply", "You said: "+said)
}

// runner runs until the test ends, and is in the list when it returns.
func (w *world) runner(id string, c runtime.Capabilities, names ...string) {
	w.t.Helper()
	ctx, end := context.WithCancel(context.Background())
	done := make(chan struct{})
	var all []runtime.Runtime
	for _, n := range names {
		all = append(all, runtime.Custom(n, c, w.agent))
	}
	go func() {
		defer close(done)
		_ = runtime.Run(ctx, runtime.Config{Handler: w.bc.Handler(), Runtimes: all, RunnerID: id})
	}()
	w.t.Cleanup(func() { end(); <-done })
	await.Until(w.t, "the runner", func() bool {
		for r, err := range w.c.AllRunners(w.t.Context()) {
			if err == nil && r.ID == id {
				return true
			}
		}
		return false
	})
}

var parks = runtime.Capabilities{Replay: true, Park: true}

// sent is a run of the command.
type sent struct {
	t        *testing.T
	out, log buffer
	in       *io.PipeWriter // the keys, in a terminal
	stop     context.CancelFunc
	done     chan error
}

func (w *world) start(o Options, terminal bool) *sent {
	ctx, stop := context.WithCancel(w.t.Context())
	s := &sent{t: w.t, stop: stop, done: make(chan error, 1)}
	o.Stdout, o.Stderr, o.URL = &s.out, &s.log, "http://here"
	if terminal {
		var r *io.PipeReader
		r, s.in = io.Pipe()
		o.Input = r
		w.t.Cleanup(func() { _ = s.in.Close() })
	}
	w.t.Cleanup(stop)
	go func() { s.done <- o.run(ctx, w.c) }()
	return s
}

func (s *sent) end() error { s.t.Helper(); return await.Get(s.t, "the command to end", s.done) }

func (s *sent) says(want string) {
	s.t.Helper()
	await.Until(s.t, want, func() bool {
		select {
		case err := <-s.done:
			s.t.Fatalf("it ended with %v, without %q:\n%s", err, want, s.log.String())
		default:
		}
		return strings.Contains(s.log.String(), want)
	})
}

func (s *sent) types(text string) {
	s.t.Helper()
	if _, err := io.WriteString(s.in, text); err != nil {
		s.t.Fatal(err)
	}
}

// thread is the one in the log.
func (s *sent) thread() string {
	s.t.Helper()
	for line := range strings.Lines(s.log.String()) {
		if id, ok := strings.CutPrefix(line, "thread "); ok {
			return strings.TrimSpace(id)
		}
	}
	s.t.Fatalf("no thread in %q", s.log.String())
	return ""
}

// answers are those that botcore has stored for a thread.
func (w *world) answers(th string) (out []string) {
	w.t.Helper()
	p, err := w.c.Events(w.t.Context(), core.ThreadID(th), 0, 500)
	if err != nil {
		w.t.Fatal(err)
	}
	for _, e := range p.Events {
		if e.Type == "answer" {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func TestNewThreadAndOn(t *testing.T) {
	w := newWorld(t)
	w.runner("one", parks, "echo")
	w.runner("two", parks, "echo") // the same name counts once
	s := w.start(Options{Message: "hello", Again: " --dir x"}, false)
	if err := s.end(); err != nil || s.out.String() != "You said: hello\n" {
		t.Fatalf("%v, %q, %q", err, s.out.String(), s.log.String())
	}
	th := s.thread()
	if want := `botcore dev send --thread ` + th + ` --dir x "..."`; !strings.Contains(s.log.String(), want) {
		t.Errorf("%q doesn't have %q", s.log.String(), want)
	}

	// Only the reply to the new message comes.
	s = w.start(Options{Message: "again", Thread: th}, false)
	if err := s.end(); err != nil || s.out.String() != "You said: again\n" || s.thread() != th {
		t.Errorf("%v, %q, %q", err, s.out.String(), s.log.String())
	}
	s = w.start(Options{Thread: th}, false)
	if err := s.end(); err == nil || !strings.Contains(err.Error(), "no turn runs") {
		t.Errorf("nothing to follow: %v", err)
	}
}

func TestUnknownThread(t *testing.T) {
	w := newWorld(t)
	real, err := w.c.Create(t.Context(), client.NewThread{Scope: core.Scope{"demo"}, Runtime: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.c.Delete(t.Context(), real); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{string(real), "nonsense"} {
		for _, message := range []string{"hello", ""} {
			s := w.start(Options{Message: message, Thread: id}, false)
			var known *Error
			if err := s.end(); !errors.As(err, &known) || !strings.Contains(known.Message, "no thread "+id) || known.Fix == "" || s.out.String() != "" {
				t.Errorf("%s, %q: %v", id, message, err)
			}
		}
	}
}

func TestRuntimes(t *testing.T) {
	w := newWorld(t)
	var known *Error
	if err := w.start(Options{Message: "hello"}, false).end(); !errors.As(err, &known) || known.Misused || !strings.Contains(known.Fix, "start a runner") {
		t.Errorf("without a runner: %v", err)
	}
	w.runner("one", parks, "echo", "other")
	if err := w.start(Options{Message: "hello"}, false).end(); !errors.As(err, &known) || !known.Misused || !strings.Contains(known.Message, "echo, other") {
		t.Errorf("with two: %v", err)
	}
	s := w.start(Options{Message: "hello", Runtime: "other"}, false)
	if err := s.end(); err != nil || s.out.String() != "You said: hello\n" {
		t.Errorf("with a choice: %v, %q", err, s.out.String())
	}
	s = w.start(Options{Message: "hello", Runtime: "none"}, false)
	s.says("No connected runner offers the runtime none")
}

func TestStreamAndStop(t *testing.T) {
	w := newWorld(t)
	w.runner("one", parks, "echo")
	s := w.start(Options{Message: "slow"}, false)
	await.Until(t, "the first text", func() bool { return s.out.String() == "begun " })
	s.stop()
	if err := s.end(); err == nil || !strings.Contains(err.Error(), "the turn goes on") {
		t.Errorf("stopped: %v", err)
	}
	on := w.start(Options{Thread: s.thread()}, false)
	await.Until(t, "the same text", func() bool { return on.out.String() == "begun " })
	w.release <- struct{}{}
	if err := on.end(); err != nil || on.out.String() != "begun ended\n" {
		t.Errorf("followed: %v, %q", err, on.out.String())
	}
}

func TestFailedTurn(t *testing.T) {
	w := newWorld(t)
	w.runner("one", parks, "echo")
	s := w.start(Options{Message: "fail"}, false)
	err := s.end()
	if err == nil || !strings.Contains(err.Error(), "the turn failed: ") || !strings.Contains(err.Error(), "broke") || strings.Contains(err.Error(), "\x1b") {
		t.Errorf("%q", err)
	}
	if !strings.Contains(s.log.String(), "--thread "+s.thread()) {
		t.Errorf("it doesn't say how to go on: %q", s.log.String())
	}
}

func TestControlCharacters(t *testing.T) {
	w := newWorld(t)
	w.runner("one", parks, "echo")
	s := w.start(Options{Message: "control"}, false)
	if err := s.end(); err != nil || s.out.String() != "a[31mbc\n\tde\n" {
		t.Errorf("%v, %q", err, s.out.String())
	}
}

func TestPermission(t *testing.T) {
	w := newWorld(t)
	w.runner("one", parks, "echo")

	// Without a terminal nothing is answered.
	s := w.start(Options{Message: "permission"}, false)
	if err := s.end(); !errors.Is(err, ErrQuestionOpen) || s.out.String() != "" {
		t.Errorf("%v, %q", err, s.out.String())
	}
	th := s.thread()
	for _, want := range []string{"botcore dev send --thread " + th, "botcore tui", "  input cwd: /home/\\u202eme\n"} {
		if !strings.Contains(s.log.String(), want) {
			t.Errorf("%q is missing in\n%s", want, s.log.String())
		}
	}
	// Also an input that ends is no answer.
	s = w.start(Options{Thread: th}, true)
	s.says("from 1 to 2: ")
	_ = s.in.Close()
	if err := s.end(); !errors.Is(err, ErrQuestionOpen) {
		t.Errorf("at the end of the input: %v", err)
	}
	if got := w.answers(th); len(got) > 0 {
		t.Fatalf("somebody answered: %q", got)
	}

	s = w.start(Options{Thread: th}, true)
	s.says("from 1 to 2: ")
	begin := "\x1b[7mbotcore asks |\x1b[0m "
	block := strings.Join([]string{"",
		"The agent asks:",
		"  The agent asks for permission: echo",
		"  name: Bash",
		"  title: echo ok # note",
		"    | rm -rf ~",
		"  input command: echo ok # note",
		"    | rm -rf ~",
		`  input cwd: /home/\u202eme`,
		"The choices:",
		`  1) [allow_once] Allow\u200b it`,
		"  2) [reject_once] Reject",
		"Your choice, a number from 1 to 2: "}, "\n"+begin)
	if !strings.Contains(s.log.String(), block) {
		t.Errorf("the question is\n%s\nwant\n%s", s.log.String(), block)
	}
	for _, wrong := range []string{"\n", "yes\n", "0\n", "3\n"} {
		s.types(wrong)
	}
	await.Until(t, "four refusals", func() bool { return strings.Count(s.log.String(), "Nothing was answered.") == 4 })
	if got := w.answers(th); len(got) > 0 {
		t.Fatalf("a wrong number answered: %q", got)
	}
	s.types("2\n")
	if err := s.end(); err != nil || s.out.String() != "p got {\"option\":\"no-id\"}\n" {
		t.Errorf("%v, %q", err, s.out.String())
	}
}

// Each answer goes to the question that shows, and what was typed before it to none.
func TestOneQuestionAtATime(t *testing.T) {
	w := newWorld(t)
	w.runner("one", parks, "echo")
	s := w.start(Options{Message: "slow"}, true)
	await.Until(t, "the first text", func() bool { return s.out.String() != "" })
	th := s.thread()
	w.release <- struct{}{}
	if err := s.end(); err != nil {
		t.Fatal(err)
	}

	s = w.start(Options{Message: "two", Thread: th}, true)
	s.says("First?")
	if strings.Contains(s.log.String(), "Second?") {
		t.Error("both show")
	}
	s.says("or else as text: ")
	s.types("yes please\n")
	s.says("Second?")
	s.says(`data: {"n":1}`)
	await.Until(t, "the second prompt", func() bool { return strings.Count(s.log.String(), "or else as text: ") == 2 })
	s.types("{\"b\":2}\n")
	if err := s.end(); err != nil || s.out.String() != "botcore asks | 1) fake\nfirst got \"yes please\"\nsecond got {\"b\":2}\n" {
		t.Errorf("%v, %q", err, s.out.String())
	}
}

// A question that is answered elsewhere goes away, and a line that was meant for it
// doesn't answer the next one.
func TestAnsweredElsewhere(t *testing.T) {
	w := newWorld(t)
	w.runner("one", runtime.Capabilities{}, "echo") // it can't park, so both are open at once
	s := w.start(Options{Message: "both"}, true)
	s.says("or else as text: ")
	th := core.ThreadID(s.thread())
	await.Until(t, "both questions", func() bool {
		p, err := w.c.Events(t.Context(), th, 0, 100)
		n := 0
		for _, e := range p.Events {
			if e.Type == "question" {
				n++
			}
		}
		return err == nil && n == 2
	})
	first, second := "a", "b"
	if strings.Contains(s.log.String(), "Question b?") {
		first, second = "b", "a"
	}
	if strings.Contains(s.log.String(), "Question "+second+"?") {
		t.Fatalf("both show:\n%s", s.log.String())
	}
	var turn core.TurnID
	for one, err := range w.c.AllTurns(t.Context(), th) {
		if err != nil {
			t.Fatal(err)
		}
		turn = one.ID
	}
	if _, err := w.c.Answer(t.Context(), th, turn, first, "elsewhere"); err != nil {
		t.Fatal(err)
	}
	s.says("Press Enter to see it")
	s.types("too late\n")
	s.says("Question " + second + "?")
	await.Until(t, "the second prompt", func() bool { return strings.Count(s.log.String(), "or else as text: ") == 2 })
	s.types("in time\n")
	if err := s.end(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(w.answers(string(th)), " "); strings.Contains(got, "too late") || !strings.Contains(got, "in time") {
		t.Errorf("the answers are %s", got)
	}
}

// A message behind a turn that asks says so, and answers nothing.
func TestBehindAQuestion(t *testing.T) {
	w := newWorld(t)
	w.runner("one", parks, "echo")
	s := w.start(Options{Message: "permission"}, false)
	_ = s.end()
	th := s.thread()
	s = w.start(Options{Message: "hello", Thread: th}, false)
	if err := s.end(); !errors.Is(err, ErrQuestionOpen) || !strings.Contains(s.log.String(), "An earlier turn") {
		t.Errorf("%v, %q", err, s.log.String())
	}
	if got := w.answers(th); len(got) > 0 {
		t.Errorf("somebody answered: %q", got)
	}
}

func TestUnreachable(t *testing.T) {
	var known *Error
	err := Run(t.Context(), Options{URL: "http://127.0.0.1:1", Token: "x", Message: "hello", Stdout: io.Discard, Stderr: io.Discard})
	if !errors.As(err, &known) || !strings.Contains(known.Fix, `start "botcore dev"`) {
		t.Errorf("%v", err)
	}
}
