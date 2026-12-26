package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// recorder stores what the agent sends during one prompt.
//
// There is always one step open, and it ends as soon as there is something worth
// storing: at the end of a message, or when an update has waited for settle.
// Events commit when their step ends, so a crash costs about a second of the
// log. A message is one step however long it takes, because its text is stored
// while it is written.
//
// Once the turn has to stop, no new step can begin. The open one then takes
// everything that is still to come.
type recorder struct {
	ctx     context.Context // the turn's, or one that ends earlier
	t       runtime.Turn
	in      *arrivals
	session string // stored as RefPrompted at the end, unless it is empty
	settle  time.Duration

	steps int
	tools map[string]ToolCall // titles and kinds seen so far, for questions
	last  string              // the last whole message
	done  *item               // the prompt's answer

	asks   sync.WaitGroup
	asked  int
	stop   context.CancelFunc // ends the questions
	asking context.Context
	mu     sync.Mutex
	askErr error // why a question got no answer
}

func newRecorder(ctx context.Context, t runtime.Turn, in *arrivals, session string, settle time.Duration) *recorder {
	r := &recorder{ctx: ctx, t: t, in: in, session: session, settle: settle, tools: make(map[string]ToolCall)}
	r.asking, r.stop = context.WithCancel(ctx)
	return r
}

// run stores everything up to the prompt's answer. It returns an error if
// something could not be stored, and then the answer may still be to come.
func (r *recorder) run() error {
	defer r.asks.Wait()
	defer r.stop()
	for r.done == nil {
		r.steps++
		// Once, because what the agent does can't be repeated.
		if _, err := r.t.Step(r.ctx, "acp/"+strconv.Itoa(r.steps), runtime.Once, r.fill); err != nil {
			return err
		}
	}
	return nil
}

// drain waits for the prompt's answer and stores nothing.
func (r *recorder) drain() {
	for r.done == nil {
		it, ok := r.in.peek()
		if !ok {
			<-r.in.arrived
			continue
		}
		r.in.drop()
		refuse(it)
		if it.kind == itemDone {
			r.done = &it
		}
	}
}

// fill does the work of one step.
func (r *recorder) fill(_ context.Context, s *runtime.Step) (any, error) {
	var (
		pending []item // reports that wait to be stored
		message strings.Builder
		id      string // the message's
		due     <-chan time.Time
	)
	endMessage := func() {
		if message.Len() > 0 {
			r.last = message.String()
			s.Emit(EventMessage, id, Text{r.last})
		}
		message.Reset()
		id = ""
	}
	flush := func() {
		for _, it := range pending {
			s.Emit(it.event, it.id, it.data)
		}
		pending = nil
		endMessage()
	}
	defer flush()

	for {
		it, ok := r.in.peek()
		if !ok {
			select {
			case <-r.in.arrived:
				continue
			case <-due:
			}
			if r.ctx.Err() == nil {
				return nil, nil
			}
			due = nil
			continue
		}

		// Whatever is of another kind than what the step holds starts a new
		// step, unless this is the last one there can be.
		var cut bool
		switch it.kind {
		case itemText:
			cut = len(pending) > 0 || message.Len() > 0 && it.id != id
		case itemEvent:
			cut = message.Len() > 0
		case itemPermission:
			// What led to the question has to come before it in the log.
			cut = len(pending) > 0 || message.Len() > 0
		}
		if cut {
			if r.ctx.Err() == nil {
				return nil, nil
			}
			flush()
		}
		r.in.drop()

		switch it.kind {
		case itemText:
			id = it.id
			message.WriteString(it.text)
			s.Text(it.text)
		case itemEvent:
			if c, ok := it.data.(*ToolCall); ok {
				known := r.tools[c.ID]
				known.ID = c.ID
				known.merge(ToolCall{Name: c.Name, Title: c.Title, Kind: c.Kind})
				r.tools[c.ID] = known
			}
			pending = add(pending, it)
			if due == nil {
				due = time.After(r.settle)
			}
		case itemPermission:
			r.ask(it.permission)
		case itemDone:
			flush()
			s.Emit(EventStop, "", it.stop)
			if it.err == nil && r.session != "" {
				s.SetRef(RefPrompted, r.session)
			}
			r.done = &it
			return nil, nil
		}
	}
}

// replaces reports whether each event of a type holds the whole state, so that
// only the last one counts.
func replaces(typ string) bool {
	switch typ {
	case EventPlan, EventUsage, EventMode,
		ExtensionPrefix + "available_commands_update",
		ExtensionPrefix + "config_option_update":
		return true
	}
	return false
}

// add puts a report behind the others, or into an earlier one that it carries
// on or replaces.
func add(pending []item, it item) []item {
	same := func(p item) bool { return p.event == it.event && p.id == it.id }
	i := slices.IndexFunc(pending, same)
	switch data := it.data.(type) {
	case *Text:
		// Thoughts keep their place between the other reports.
		if n := len(pending); n > 0 && same(pending[n-1]) {
			pending[n-1].data.(*Text).Text += data.Text
			return pending
		}
	case *ToolCall:
		if i >= 0 {
			pending[i].data.(*ToolCall).merge(*data)
			return pending
		}
	default:
		if i >= 0 && replaces(it.event) {
			pending[i].data = it.data
			return pending
		}
	}
	return append(pending, it)
}

// ask puts a request for permission to the thread's clients, without holding up
// the recording: the agent may be doing something else meanwhile.
func (r *recorder) ask(p *permission) {
	if r.asking.Err() != nil {
		p.reply <- ""
		return
	}
	known := r.tools[p.ToolCall.ID]
	known.ID = p.ToolCall.ID
	known.merge(p.ToolCall)
	p.ToolCall = known
	r.asked++
	key := "acp/ask/" + strconv.Itoa(r.asked)

	ctx, cancel := context.WithCancel(r.asking)
	undo := context.AfterFunc(p.ctx, cancel)
	r.asks.Add(1)
	go func() {
		defer r.asks.Done()
		defer cancel()
		defer undo()
		option, err := decide(ctx, r.t, key, p.Permission)
		if err != nil && ctx.Err() == nil {
			r.mu.Lock()
			r.askErr = err
			r.mu.Unlock()
		}
		p.reply <- option
	}()
}

// decide asks until the answer is one of the options. Any failure means that the
// agent gets no permission.
func decide(ctx context.Context, t runtime.Turn, key string, p Permission) (option string, err error) {
	what := p.ToolCall.Title
	if what == "" {
		what = p.ToolCall.Name
	}
	if what == "" {
		what = "a tool call"
	}
	data, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	text := "The agent asks for permission: " + what
	for try := 1; ; try++ {
		k := key
		if try > 1 {
			k += "/" + strconv.Itoa(try)
		}
		a, err := t.Ask(ctx, k, runtime.Question{Text: text, Data: data})
		if err != nil {
			return "", err
		}
		var choice PermissionAnswer
		if a.Decode(&choice) != nil {
			_ = a.Decode(&choice.Option) // a bare id is fine too
		}
		if slices.ContainsFunc(p.Options, func(o PermissionOption) bool { return o.ID == choice.Option }) {
			return choice.Option, nil
		}
		text = fmt.Sprintf("The answer has to be {\"option\": id}, with the id of one of the options. The agent asks for permission: %s", what)
	}
}

// questionError is why the last question that failed got no answer, or nil.
func (r *recorder) questionError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.askErr
}

// stopReasonCancelled is how an agent says that it stopped because it was told
// to, or because it didn't get a permission.
const stopReasonCancelled = "cancelled"

// outcome decides how a turn ended that wasn't told to stop.
func (r *recorder) outcome() error {
	switch {
	case r.done.err != nil:
		return r.done.err
	case r.done.stop.Reason == stopReasonCancelled:
		if err := r.questionError(); err != nil {
			return fmt.Errorf("the agent stopped, because its question got no answer: %w", err)
		}
		return errors.New("the agent stopped its work as cancelled")
	}
	r.t.SetResult(Result{Text: r.last, StopReason: r.done.stop.Reason})
	return nil
}

// graceFor is how long an agent may take to stop, given why it has to.
func graceFor(cause error, limit time.Duration) time.Duration {
	switch {
	case errors.Is(cause, core.ErrCancelled):
		return limit
	case errors.Is(cause, core.ErrLeaseLost):
		// The thread belongs to someone else.
		return 0
	default:
		// The runner is stopping, and its other threads want to be paused too.
		return min(limit, stopWait)
	}
}
