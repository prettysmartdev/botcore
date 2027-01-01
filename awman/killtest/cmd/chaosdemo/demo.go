//go:build unix

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// What the demo kills, in this order.
const (
	sandbox = "sandbox"
	runner  = "runner"
	awman   = "awman"
	botcore = "botcore"
	// machine is everything at once: the whole machine.
	machine = "machine"
)

// world is where the demo runs: the processes of one machine, or the pods of a
// namespace.
type world interface {
	// title is the first line of the output. It says what is real here and what
	// is played.
	title() string
	// start brings up the ledger, botcore, awman and the runner.
	start(ctx context.Context) error
	// stop ends what start brought up, and removes its files unless they are
	// to be kept.
	stop(keep bool)
	// botcore's client, the ledger, and the bot of a thread with one of the two
	// runtimes, plain or journaled.
	client() *client.Client
	ledger() string
	bot(runtime string) client.NewBot
	// prompt is what makes the agent of a runtime do these actions, one after the
	// other.
	prompt(runtime, name string, acts []string) string
	// kill ends a victim as a crash does, returns when it is gone, and says what
	// it did. The sandbox is that of the turn.
	kill(ctx context.Context, victim string, t *turn) (string, error)
	// restore starts a victim again, and says what it did, or nothing if there
	// is nothing to start.
	restore(ctx context.Context, victim string) (string, error)
	// sandboxes lists those that run.
	sandboxes(ctx context.Context) ([]string, error)
	// bound is how long a turn may take to end, and anything else to happen.
	bound() time.Duration
	// logs says where to look after a failure.
	logs() string
}

// turn is one that the demo has submitted.
type turn struct {
	turnResult
	thread core.ThreadID
	id     core.TurnID
	prompt string
}

// options are what the command line says.
type options struct {
	out io.Writer
	// killAwman is "auto", "yes" or "no".
	killAwman string
	// machine adds the last kill, of everything at once.
	machine bool
	// self is this program, which is also the retry loop.
	self string

	// The tests change what the demo sees with these, to see it fail.
	seen     func([]core.Event) []core.Event
	atTheEnd func(d *demo) error
}

type demo struct {
	w    world
	o    options
	book *book
	c    *client.Client
	dir  string // for the retry loop's files

	began time.Time
	mu    sync.Mutex // guards what follows, and the output
	recs  []record
	held  []string
	turns []*turn
	notes []string
}

// say prints one line of what happens, with the time since the start.
func (d *demo) say(what, format string, args ...any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.line(what, format, args...)
}

func (d *demo) line(what, format string, args ...any) {
	fmt.Fprintf(d.o.out, "%6.1fs  %-7s %s\n", time.Since(d.began).Seconds(), what, fmt.Sprintf(format, args...))
}

// run is the whole demo. Its error is why it failed.
func run(ctx context.Context, w world, o options) (err error) {
	d := &demo{w: w, o: o, began: time.Now()}
	fmt.Fprintln(o.out, w.title())
	fmt.Fprintln(o.out)
	defer func() {
		// Whoever stops the demo has no failure to look into.
		if err != nil && ctx.Err() != nil {
			fmt.Fprintln(o.out, "\nThe demo was stopped, and removes what it started. A second Ctrl-C leaves the rest.")
			w.stop(false)
			err = errors.New("stopped before its end, so it shows nothing")
			return
		}
		w.stop(err != nil)
		if err != nil {
			fmt.Fprintf(o.out, "\nThe logs are kept: %s\n", w.logs())
		}
	}()
	d.say("start", "the ledger, botcore, awman and the runner")
	if err := w.start(ctx); err != nil {
		return fmt.Errorf("starting: %w", err)
	}
	d.book, d.c = newBook(w.ledger()), w.client()
	if d.dir, err = os.MkdirTemp("", "chaosdemo-loop-"); err != nil {
		return err
	}
	defer os.RemoveAll(d.dir)

	following, stop := context.WithCancel(ctx)
	followed := make(chan struct{})
	go func() {
		defer close(followed)
		d.follow(following)
	}()
	defer func() {
		stop()
		<-followed
	}()

	for _, runtime := range []string{plain, journaled} {
		if err := d.job(ctx, runtime); err != nil {
			return err
		}
	}
	return d.end(ctx, stop, followed)
}

// job is one thread from its first turn to its last, with a kill in each turn between.
func (d *demo) job(ctx context.Context, runtime string) error {
	prefix, what := "", "a plain agent, whose turn stops when it is cut off"
	if runtime == journaled {
		prefix, what = journalPrefix, "aw with botcore's journal, whose turn goes on"
	}
	d.say("thread", "%s", what)
	th, err := d.thread(ctx, runtime)
	if err != nil {
		return err
	}
	if _, err := d.round(ctx, th, runtime, prefix+"first", 3, ""); err != nil {
		return err
	}
	victims := []string{sandbox, runner, awman, botcore}
	if d.o.machine {
		victims = append(victims, machine)
	}
	for _, v := range victims {
		if v == awman && d.o.killAwman == "no" {
			const why = "awman is not killed alone: `-kill-awman no` says so."
			d.say("skip", why)
			if runtime == plain {
				d.mu.Lock()
				d.notes = append(d.notes, "Not shown: "+why)
				d.mu.Unlock()
			}
			continue
		}
		if _, err := d.round(ctx, th, runtime, prefix+v, 4, v); err != nil {
			return err
		}
	}
	// The thread goes on. A turn that awman fails by itself is no answer to
	// that, so another one is asked.
	for try, name := 1, "last"; ; try, name = try+1, fmt.Sprintf("last-%d", try+1) {
		t, err := d.round(ctx, th, runtime, prefix+name, 3, "")
		if err != nil {
			return err
		}
		if t.Status == "done" || knownFault(t.turnResult) == "" || try == 3 {
			return nil
		}
	}
}

// journalPrefix begins the names of the turns with the journal, and so those of their
// actions.
const journalPrefix = "aw-"

// thread makes the bot and the thread of a job.
func (d *demo) thread(ctx context.Context, runtime string) (th core.ThreadID, err error) {
	bot := d.w.bot(runtime)
	err = d.patiently(ctx, "make the thread", func(ctx context.Context) error {
		if _, _, err := d.c.PutBot(ctx, bot); err != nil {
			return err
		}
		// A thread that an earlier try made, whose answer got lost, stays empty.
		var err error
		th, err = d.c.Create(ctx, client.NewThread{Scope: core.Scope{"chaos-demo"}, Bot: bot.Name})
		return err
	})
	return th, err
}

// patiently repeats a call while botcore is away, for as long as the world
// allows.
func (d *demo) patiently(ctx context.Context, what string, call func(context.Context) error) error {
	end := time.Now().Add(d.w.bound())
	for {
		err := call(ctx)
		if err == nil {
			return nil
		}
		if errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrInvalid) || errors.Is(err, core.ErrDenied) || time.Now().After(end) || ctx.Err() != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// over is an error that waiting longer can't mend.
type over struct{ error }

// until waits for something, for as long as the world allows. The error of ok
// says why not yet, unless it is one that is over.
func (d *demo) until(ctx context.Context, what string, ok func() (bool, error)) error {
	end := time.Now().Add(d.w.bound())
	var last error
	for {
		is, err := ok()
		if is {
			return nil
		}
		if errors.As(err, &over{}) {
			return fmt.Errorf("this can't come any more: %s (%w)", what, err)
		}
		if err != nil {
			last = err
		}
		if time.Now().After(end) || ctx.Err() != nil {
			if last != nil {
				return fmt.Errorf("waited %v for this, and it did not come: %s (%v)", d.w.bound(), what, last)
			}
			return fmt.Errorf("waited %v for this, and it did not come: %s", d.w.bound(), what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// follow prints each action as it reaches the ledger, until ctx is over.
func (d *demo) follow(ctx context.Context) {
	for ctx.Err() == nil {
		d.mu.Lock()
		n := len(d.recs)
		d.mu.Unlock()
		recs, err := d.book.after(ctx, n, 2*time.Second)
		if err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		d.take(recs)
	}
}

// take adds records that were read after those that are known.
func (d *demo) take(recs []record) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, r := range recs {
		if r.Seq != len(d.recs)+1 {
			continue // read twice
		}
		d.recs = append(d.recs, r)
		if r.Kind != "act" {
			continue
		}
		id, who := r.ID, "the job"
		if rest, ok := strings.CutPrefix(r.ID, loopPrefix); ok {
			id, who = rest, "the retry loop"
		}
		n := 0
		for _, old := range d.recs {
			if old.Kind == "act" && old.ID == r.ID {
				n++
			}
		}
		more := ""
		if n > 1 {
			more = fmt.Sprintf(", FOR THE %s TIME", ordinal(n))
		} else if slices.Contains(d.held, r.ID) {
			more = ", and its answer is held back"
		}
		d.line("action", "%s reached the ledger from %s%s", id, who, more)
	}
}

func ordinal(n int) string {
	switch n {
	case 2:
		return "SECOND"
	case 3:
		return "THIRD"
	}
	return fmt.Sprintf("%dTH", n)
}

func (d *demo) records() []record {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.recs)
}

func (d *demo) arrived(id string) bool {
	return slices.ContainsFunc(d.records(), func(r record) bool { return r.Kind == "act" && r.ID == id })
}

// round runs one turn of the job, and the same actions in the retry loop. If
// there is a victim, it dies when the second action of both has reached the
// ledger and before either has an answer, and the retry loop dies with it.
func (d *demo) round(ctx context.Context, th core.ThreadID, runtime, name string, actions int, victim string) (*turn, error) {
	acts := make([]string, actions)
	for i := range acts {
		acts[i] = fmt.Sprintf("%s/%d", name, i+1)
	}
	t := &turn{turnResult: turnResult{Name: name, Victim: victim, Acts: acts, Journal: runtime == journaled},
		thread: th, prompt: d.w.prompt(runtime, name, acts)}
	at := acts[1]
	if victim == "" {
		d.say("turn", "%s: %d actions, and nothing is killed", name, actions)
	} else {
		d.say("turn", "%s: %d actions, and %s dies during the second", name, actions, article(victim))
		d.mu.Lock()
		d.held = []string{at, loopPrefix + at}
		d.mu.Unlock()
		if err := d.book.hold(ctx, at, loopPrefix+at); err != nil {
			return nil, err
		}
	}
	err := d.patiently(ctx, "submit the turn "+name, func(ctx context.Context) error {
		// The name is the key, so a submit whose answer got lost makes no second turn.
		sub, err := d.c.Submit(ctx, th, client.Input{Text: t.prompt, Key: name})
		t.id = sub.Turn
		return err
	})
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.turns = append(d.turns, t)
	d.mu.Unlock()
	loop := &proc{name: "the retry loop", path: d.o.self, log: filepath.Join(d.dir, "loop.log"),
		args: append([]string{"retry", "-ledger", d.w.ledger(), "-state", filepath.Join(d.dir, name+".done")}, acts...)}
	if err := loop.start(); err != nil {
		return nil, err
	}
	defer loop.kill()

	if victim != "" {
		err := d.until(ctx, "the action "+at+" reaches the ledger from the job and from the retry loop", func() (bool, error) {
			if ended, _ := d.ended(ctx, t); ended {
				return false, over{fmt.Errorf("the turn has ended already, as %s: %s", t.Status, t.Error)}
			}
			return d.arrived(at) && d.arrived(loopPrefix+at), nil
		})
		if err != nil {
			return nil, err
		}
		did, err := d.w.kill(ctx, victim, t)
		if err != nil {
			return nil, fmt.Errorf("killing %s: %w", article(victim), err)
		}
		loop.kill()
		d.say("kill", "%s, and the retry loop", did)
		if err := d.book.release(ctx); err != nil {
			return nil, err
		}
		d.mu.Lock()
		d.held = nil
		d.mu.Unlock()
		did, err = d.w.restore(ctx, victim)
		if err != nil {
			return nil, fmt.Errorf("starting %s again: %w", article(victim), err)
		}
		if did != "" {
			did += ", and "
		}
		d.say("start", "%sthe retry loop again", did)
		if err := loop.start(); err != nil {
			return nil, err
		}
	}
	if err := d.until(ctx, "the retry loop is through its list", func() (bool, error) { return !loop.running(), nil }); err != nil {
		return nil, err
	}
	err = d.until(ctx, "the turn "+name+" ends", func() (bool, error) { return d.ended(ctx, t) })
	if err != nil {
		return nil, err
	}
	if t.Status == "done" {
		d.say("end", "the turn %s is done", name)
	} else {
		d.say("end", "the turn %s is %s: %s", name, t.Status, t.Error)
	}
	if fault := knownFault(t.turnResult); fault != "" {
		d.say("note", "%s", fault)
		d.mu.Lock()
		d.notes = append(d.notes, fmt.Sprintf("The turn %s: %s. It is reported as %s.", name, fault, t.Status))
		d.mu.Unlock()
	} else if victim == "" && t.Status != "done" {
		// Nothing that comes after it would mean anything.
		return nil, fmt.Errorf("the turn %s is %s although nothing was killed: %s", name, t.Status, t.Error)
	}
	return t, nil
}

func article(victim string) string {
	switch victim {
	case machine:
		return "everything at once"
	case awman, botcore:
		return victim
	}
	return "the " + victim
}

// events reads the whole log of a thread.
func (d *demo) events(ctx context.Context, th core.ThreadID) ([]core.Event, error) {
	var all []core.Event
	for {
		page, err := d.c.Events(ctx, th, int64(len(all)), 0)
		if err != nil {
			return nil, err
		}
		all = append(all, page.Events...)
		if int64(len(all)) >= page.LastSeq || len(page.Events) == 0 {
			break
		}
	}
	if d.o.seen != nil {
		all = d.o.seen(all)
	}
	return all, nil
}

// ended reads from the log whether a turn has ended, how often and how, and
// which of its actions the log has. An error means that botcore is away.
func (d *demo) ended(ctx context.Context, t *turn) (bool, error) {
	events, err := d.events(ctx, t.thread)
	if err != nil {
		return false, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	read(events, t)
	return t.Ends > 0, nil
}

// read fills in what the log says of a turn.
func read(events []core.Event, t *turn) {
	t.Ends, t.Logged, t.Returned = 0, nil, nil
	for _, e := range events {
		if e.Turn != t.id {
			continue
		}
		switch e.Type {
		case "turn.ended":
			var end struct{ Status, Error string }
			_ = json.Unmarshal(e.Data, &end)
			if t.Ends++; t.Ends == 1 {
				t.Status, t.Error = end.Status, end.Error
			}
		case "tool_call":
			// With the journal, a call has a second event once its result is stored.
			var call struct{ ID, Status string }
			_ = json.Unmarshal(e.Data, &call)
			for _, act := range t.Acts {
				if called(string(e.Data), act) && !slices.Contains(t.Logged, act) {
					t.Logged = append(t.Logged, act)
				}
				if t.Journal && call.ID == act && call.Status == "completed" && !slices.Contains(t.Returned, act) {
					t.Returned = append(t.Returned, act)
				}
			}
		}
	}
}

// called says whether the data of a tool call names an action, and not one
// whose name only begins with it.
func called(data, act string) bool {
	for rest := data; ; {
		i := strings.Index(rest, act)
		if i < 0 {
			return false
		}
		rest = rest[i+len(act):]
		if rest == "" || rest[0] < '0' || rest[0] > '9' {
			return true
		}
	}
}

// end waits until nothing runs any more, reads everything once more, prints the
// table and judges.
func (d *demo) end(ctx context.Context, stop func(), followed <-chan struct{}) error {
	var left []string
	// A sandbox whose runner died goes on until the next runner on its machine
	// stops it, which has happened by now, or it ends by itself.
	// A look that fails is no look: the demo then can't say that none is left.
	var looked error
	_ = d.until(ctx, "no sandbox runs", func() (bool, error) {
		left, looked = d.w.sandboxes(ctx)
		return looked == nil && len(left) == 0, nil
	})
	if looked != nil {
		return fmt.Errorf("looking for sandboxes that are left: %w", looked)
	}
	if d.o.atTheEnd != nil {
		if err := d.o.atTheEnd(d); err != nil {
			return err
		}
		var err error
		if left, err = d.w.sandboxes(ctx); err != nil {
			return err
		}
	}
	stop()
	<-followed
	recs, err := d.book.after(ctx, len(d.records()), 0)
	if err != nil {
		return fmt.Errorf("reading the ledger: %w", err)
	}
	d.take(recs)
	d.mu.Lock()
	defer d.mu.Unlock()
	logs := map[core.ThreadID][]core.Event{}
	o := outcome{Records: slices.Clone(d.recs), Sandboxes: left}
	for _, t := range d.turns {
		if _, have := logs[t.thread]; !have {
			if logs[t.thread], err = d.events(ctx, t.thread); err != nil {
				return fmt.Errorf("reading the thread's log: %w", err)
			}
		}
		read(logs[t.thread], t)
		o.Turns = append(o.Turns, t.turnResult)
	}

	out := d.o.out
	fmt.Fprintln(out, "\nHow often each action reached the ledger:")
	fmt.Fprintln(out)
	table(out, o)
	fmt.Fprintln(out)
	summary(out, o)
	if len(left) == 0 {
		fmt.Fprintln(out, "The sandboxes:  none is running.")
	}
	for _, note := range d.notes {
		fmt.Fprintln(out, note)
	}
	wrong := problems(o)
	if len(wrong) == 0 {
		fmt.Fprintln(out, "\nThe job kept its promise: no action of it reached the ledger twice, every turn ended once, every turn with the journal is done, and no sandbox is left.")
		return nil
	}
	fmt.Fprintln(out, "\nTHE DEMO FAILED:")
	for _, p := range wrong {
		fmt.Fprintln(out, "  - "+p)
	}
	return fmt.Errorf("%d things are wrong", len(wrong))
}
