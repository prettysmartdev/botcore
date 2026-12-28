package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/e2e/report"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// driver submits turns as an app would and remembers all of them. It is also the ledger of
// the stand-in's agents.
type driver struct {
	app, admin *client.Client
	scope      core.Scope

	mu      sync.Mutex
	threads map[core.ThreadID]*thread
	turns   []*report.HostTurn // in the order of their submits
	acts    []report.Act
	busy    int // threads that many still submits on
	stopped bool
	wrong   []string
}

type thread struct {
	reading sync.Mutex
	bot     string
	seen    int64
	turns   map[core.TurnID]*report.HostTurn
}

func control(ctx context.Context) error {
	url := os.Getenv("BOTCORE_URL")
	d := &driver{
		app:   client.New(client.Config{URL: url, Token: os.Getenv("E2E_TOKEN")}),
		admin: client.New(client.Config{URL: url, Token: os.Getenv("E2E_ADMIN_TOKEN")}),
		scope: core.Scope{os.Getenv("E2E_TENANT"), "hosts"}, threads: map[core.ThreadID]*thread{},
	}
	mux := http.NewServeMux()
	for _, kind := range []string{"start", "act", "mark", "clone"} {
		mux.HandleFunc("POST /"+kind, func(_ http.ResponseWriter, r *http.Request) {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.acts = append(d.acts, report.Act{Kind: kind, ID: r.FormValue("id"), Command: r.FormValue("command"), Attempt: r.FormValue("attempt")})
		})
	}
	handle(mux, "bot", func(ctx context.Context, in client.NewBot) (any, error) {
		_, _, err := d.admin.PutBot(ctx, in)
		return struct{}{}, err
	})
	handle(mux, "turn", d.submit)
	handle(mux, "turns", d.list)
	handle(mux, "many", func(_ context.Context, in report.HostTurns) (any, error) { d.many(ctx, in); return struct{}{}, nil })
	handle(mux, "busy", func(context.Context, struct{}) (any, error) {
		d.mu.Lock()
		defer d.mu.Unlock()
		if len(d.wrong) > 0 {
			return nil, errors.New(strings.Join(d.wrong, "; "))
		}
		return d.busy, nil
	})
	handle(mux, "stop", func(context.Context, struct{}) (any, error) {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.stopped = true
		return struct{}{}, nil
	})
	handle(mux, "acts", func(context.Context, struct{}) (any, error) {
		d.mu.Lock()
		defer d.mu.Unlock()
		return slices.Clone(d.acts), nil
	})
	go listen(ctx, otherPort, http.NotFoundHandler())
	return listen(ctx, port, mux)
}

func handle[In any](mux *http.ServeMux, path string, do func(context.Context, In) (any, error)) {
	mux.HandleFunc("POST /ask/"+path, func(w http.ResponseWriter, r *http.Request) {
		var in In
		err := json.NewDecoder(r.Body).Decode(&in)
		var out any
		if err == nil {
			out, err = do(r.Context(), in)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		json.NewEncoder(w).Encode(out)
	})
}

type order struct{ Bot, Thread, Name, Prompt string }

// submit puts a turn on a thread, or on a new one.
func (d *driver) submit(ctx context.Context, in order) (any, error) {
	id := core.ThreadID(in.Thread)
	if id == "" {
		err := patiently(ctx, func(ctx context.Context) (err error) {
			id, err = d.app.Create(ctx, client.NewThread{Scope: d.scope, Bot: in.Bot})
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("create a thread: %w", err)
		}
		d.mu.Lock()
		d.threads[id] = &thread{bot: in.Bot, turns: map[core.TurnID]*report.HostTurn{}}
		d.mu.Unlock()
	}
	var got client.Submitted
	// The name is the key, so a submit whose answer got lost makes no second turn.
	err := patiently(ctx, func(ctx context.Context) (err error) {
		got, err = d.app.Submit(ctx, id, client.Input{Text: in.Prompt, Key: in.Name})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("submit a turn: %w", err)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	th := d.threads[id]
	if th == nil {
		return nil, fmt.Errorf("no thread %s", id)
	}
	turn := th.turn(got.Turn, id)
	turn.Name = in.Name
	d.turns = append(d.turns, turn)
	return *turn, nil
}

// patiently repeats a call while botcore is away.
func patiently(ctx context.Context, call func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		err := call(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return err
		}
	}
}

func (th *thread) turn(id core.TurnID, of core.ThreadID) *report.HostTurn {
	if th.turns[id] == nil {
		th.turns[id] = &report.HostTurn{Bot: th.bot, Thread: string(of), Turn: string(id)}
	}
	return th.turns[id]
}

// read follows a thread's log to its end.
func (d *driver) read(ctx context.Context, id core.ThreadID) error {
	d.mu.Lock()
	th := d.threads[id]
	d.mu.Unlock()
	th.reading.Lock()
	defer th.reading.Unlock()
	for {
		page, err := d.app.Events(ctx, id, th.seen, 500)
		if err != nil {
			return err
		}
		if len(page.Events) == 0 {
			return nil
		}
		d.mu.Lock()
		for _, e := range page.Events {
			th.seen = e.Seq
			if e.Turn == "" {
				continue
			}
			turn := th.turn(e.Turn, id)
			var data struct{ Status, Error, Text, Title string }
			switch e.Type {
			case "turn.started":
				turn.Starts++
			case "turn.ended":
				err = json.Unmarshal(e.Data, &data)
				turn.Ends++
				turn.Status, turn.Error = data.Status, data.Error
			case "message", "tool_call":
				err = json.Unmarshal(e.Data, &data)
				turn.Said = append(turn.Said, data.Text+data.Title)
			}
			if err != nil {
				d.mu.Unlock()
				return fmt.Errorf("event %d of %s: %w", e.Seq, id, err)
			}
		}
		d.mu.Unlock()
	}
}

// list gives the turns of a bot, with what the logs say by now.
func (d *driver) list(ctx context.Context, in order) (any, error) {
	d.mu.Lock()
	ids := slices.Collect(maps.Keys(d.threads))
	ids = slices.DeleteFunc(ids, func(id core.ThreadID) bool { return d.threads[id].bot != in.Bot })
	d.mu.Unlock()
	errs := make([]error, len(ids))
	var all sync.WaitGroup
	few := make(chan struct{}, 8)
	for i, id := range ids {
		all.Go(func() {
			few <- struct{}{}
			errs[i] = d.read(ctx, id)
			<-few
		})
	}
	all.Wait()
	d.mu.Lock()
	defer d.mu.Unlock()
	out := []report.HostTurn{}
	for _, turn := range d.turns {
		if turn.Bot == in.Bot {
			one := *turn
			one.Said = slices.Clone(turn.Said)
			out = append(out, one)
		}
	}
	return out, errors.Join(errs...)
}

// many submits turns in the background, until there were enough or somebody says stop. A
// thread gets its next turn when the last one has ended, however it did.
func (d *driver) many(ctx context.Context, in report.HostTurns) {
	names := make(chan string, in.Turns)
	for i := range in.Turns {
		names <- fmt.Sprintf("%s-%d", in.Name, i)
	}
	close(names)
	d.mu.Lock()
	d.busy += in.Threads
	d.stopped = false
	d.mu.Unlock()
	for range in.Threads {
		go func() {
			err := d.use(ctx, in, names)
			d.mu.Lock()
			defer d.mu.Unlock()
			d.busy--
			if err != nil {
				d.wrong = append(d.wrong, err.Error())
			}
		}()
	}
}

func (d *driver) use(ctx context.Context, in report.HostTurns, names <-chan string) error {
	id := ""
	for name := range names {
		d.mu.Lock()
		stopped := d.stopped
		d.mu.Unlock()
		if stopped {
			return nil
		}
		got, err := d.submit(ctx, order{Bot: in.Bot, Thread: id, Name: name, Prompt: strings.ReplaceAll(in.Prompt, "NAME", name)})
		if err != nil {
			return err
		}
		turn := got.(report.HostTurn)
		id = turn.Thread
		for ended := false; !ended; {
			select {
			case <-time.After(500 * time.Millisecond):
			case <-ctx.Done():
				return nil
			}
			// botcore can be away for a moment. A turn that never ends is the test's to find.
			_ = d.read(ctx, core.ThreadID(id))
			d.mu.Lock()
			ended = d.threads[core.ThreadID(id)].turns[core.TurnID(turn.Turn)].Ends > 0
			d.mu.Unlock()
		}
	}
	return nil
}
