// The Go conformance client: the client and BFF parts of the SDK, for "The
// client contract" of conformance/README.md. It uses only their public API.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/conformance/runners/go/telemetry"
	"github.com/prettysmartdev/botcore/sdk/bff"
	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
)

// config is the JSON in CONFORMANCE_CONFIG.
type config struct {
	BotcoreURL     string `json:"botcore_url"`
	Token          string `json:"token"`
	HeartbeatMS    int    `json:"heartbeat_ms"`
	MaxStreamAgeMS int    `json:"max_stream_age_ms"`
	LoginRecheckMS int    `json:"login_recheck_ms"`
	MaxStreams     int    `json:"max_streams_per_login"`
	telemetry.Config
}

type grant struct {
	Scope []string    `json:"scope"`
	Verbs []core.Verb `json:"verbs"`
}

// command is a line on stdin, with the fields of every op.
type command struct {
	ID    int    `json:"id"`
	Op    string `json:"op"`
	Grant *grant `json:"grant"`

	Scope    []string          `json:"scope"`
	Runtime  string            `json:"runtime"`
	Bot      string            `json:"bot"`
	Labels   map[string]string `json:"labels"`
	Thread   core.ThreadID     `json:"thread"`
	Tree     core.ThreadID     `json:"tree"`
	Turn     core.TurnID       `json:"turn"`
	Text     string            `json:"text"`
	Messages []core.Message    `json:"messages"`
	Key      string            `json:"key"`
	Mode     string            `json:"mode"`
	Answer   any               `json:"answer"`
	After    int64             `json:"after"`
	Limit    int               `json:"limit"`
	Name     string            `json:"name"`
	Version  int               `json:"version"`
	Refs     map[string]string `json:"refs"`
	Sub      string            `json:"sub"`
	Selector selector          `json:"selector"`
	Cursor   string            `json:"cursor"`
	Start    string            `json:"start"`
	Session  string            `json:"session"`
	Login    *said             `json:"login"`
	Times    int               `json:"times"`
	Under    []string          `json:"under"`
	Status   string            `json:"status"`
	IDPrefix string            `json:"id_prefix"`
	Page     string            `json:"page"`
	IDs      []string          `json:"ids"`
}

type selector struct {
	Thread core.ThreadID `json:"thread"`
	Tree   core.ThreadID `json:"tree"`
	Under  []string      `json:"under"`
	AnyOf  []selector    `json:"any_of"`
}

func (s selector) rule() client.Selector {
	switch {
	case s.AnyOf != nil:
		var all []client.Selector
		for _, one := range s.AnyOf {
			all = append(all, one.rule())
		}
		return client.AnyOf(all...)
	case s.Thread != "":
		return client.Thread(s.Thread)
	case s.Tree != "":
		return client.Tree(s.Tree)
	}
	return client.Under(s.Under...)
}

type event struct {
	Thread  core.ThreadID   `json:"thread"`
	Seq     int64           `json:"seq"`
	Turn    core.TurnID     `json:"turn,omitempty"`
	StepKey string          `json:"step_key,omitempty"`
	Type    string          `json:"type"`
	ID      string          `json:"id,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
	Time    string          `json:"time"`
}

func toEvent(e core.Event) event {
	return event{e.Thread, e.Seq, e.Turn, e.StepKey, e.Type, e.ID, e.Data, e.Time.UTC().Format("2006-01-02T15:04:05.000Z")}
}

type text struct {
	Thread  core.ThreadID `json:"thread"`
	Turn    core.TurnID   `json:"turn"`
	StepKey string        `json:"step_key"`
	Attempt int           `json:"attempt"`
	Offset  int64         `json:"offset"`
	Text    string        `json:"text"`
}

type bot struct {
	Name    string            `json:"name"`
	Version int               `json:"version"`
	Runtime string            `json:"runtime"`
	Refs    map[string]string `json:"refs"`
	Created *bool             `json:"created,omitempty"`
}

func toBot(b client.Bot, created *bool) bot {
	if b.Refs == nil {
		b.Refs = map[string]string{}
	}
	return bot{b.Name, b.Version, b.Runtime, b.Refs, created}
}

type object = map[string]any

func main() {
	if err := run(); err != nil {
		slog.Error("the client stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	var cfg config
	if err := json.Unmarshal([]byte(os.Getenv("CONFORMANCE_CONFIG")), &cfg); err != nil {
		return fmt.Errorf("reading CONFORMANCE_CONFIG: %w", err)
	}
	tracers, meters, flush, err := cfg.Config.Start()
	if err != nil {
		return err
	}
	defer flush()
	root := client.New(client.Config{URL: cfg.BotcoreURL, Token: cfg.Token, TracerProvider: tracers, MeterProvider: meters})
	p := &program{root: root, following: map[string]context.CancelFunc{}, sessions: map[string]*session{}}
	recheck := time.Duration(cfg.LoginRecheckMS) * time.Millisecond
	if recheck == 0 {
		recheck = -1
	}
	h, err := bff.New(bff.Config{
		Client: root, LoginWithKey: p.login, Path: "/bff", LoginRecheck: recheck, MaxStreamsPerLogin: cfg.MaxStreams,
		Heartbeat: time.Duration(cfg.HeartbeatMS) * time.Millisecond, MaxStreamAge: time.Duration(cfg.MaxStreamAgeMS) * time.Millisecond,
	})
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	go func() { slog.Error("the BFF stopped", "err", http.Serve(ln, h)) }()

	p.bff = h
	p.print(object{"bff_url": "http://" + ln.Addr().String() + "/bff"})
	in := bufio.NewReader(os.Stdin)
	for {
		line, err := in.ReadBytes('\n')
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		var c command
		if err := json.Unmarshal(line, &c); err != nil {
			return fmt.Errorf("reading the command %q: %w", line, err)
		}
		if c.Op == "subscribe" || c.Op == "unsubscribe" {
			p.run(c) // at once, and in this order
		} else {
			go p.run(c)
		}
	}
}

// said is what a browser says about its login: a grant, an error, or the name of
// a session.
type said struct {
	grant
	Error *struct {
		Code    core.Code `json:"code"`
		Message string    `json:"message"`
	} `json:"error"`
	Session string `json:"session"`
}

// session is a login that the suite can change.
type session struct {
	login, before *said // before applies again after times calls, if that isn't 0
	times, asked  int
}

func (p *program) setSession(name string, login *said, times int) (asked int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sessions[name]
	if s == nil {
		s = &session{}
		p.sessions[name] = s
	}
	s.login, s.before, s.times = login, s.login, times
	return s.asked
}

func (p *program) session(name string) *said {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sessions[name]
	if s == nil {
		return nil
	}
	s.asked++
	login := s.login
	if s.times > 0 {
		if s.times--; s.times == 0 {
			s.login = s.before
		}
	}
	return login
}

func (p *program) asked(name string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if s := p.sessions[name]; s != nil {
		return s.asked
	}
	return 0
}

// login takes the browser's word for its grant. No real app may do that.
func (p *program) login(r *http.Request) (*core.Grant, string, error) {
	raw, err := url.PathUnescape(r.Header.Get("Conformance-Login"))
	if raw == "" || err != nil {
		return nil, "", err
	}
	var g *said
	if err = json.Unmarshal([]byte(raw), &g); err != nil {
		return nil, "", err
	}
	if g != nil && g.Session != "" {
		login, err := p.session(g.Session).answer()
		return login, g.Session, err
	}
	login, err := g.answer()
	return login, "", err
}

func (g *said) answer() (*core.Grant, error) {
	if g == nil {
		return nil, nil
	}
	switch e := g.Error; {
	case e == nil:
		return g.core(), nil
	case e.Code == "":
		return nil, errors.New(e.Message)
	default:
		return nil, &core.Error{Code: e.Code, Message: e.Message}
	}
}

func (g *grant) core() *core.Grant {
	if g == nil {
		return nil
	}
	return &core.Grant{Scope: g.Scope, Verbs: g.Verbs}
}

type program struct {
	root *client.Client
	bff  *bff.Handler
	out  sync.Mutex

	mu        sync.Mutex
	following map[string]context.CancelFunc
	sessions  map[string]*session
}

func (p *program) print(line any) {
	raw, err := json.Marshal(line)
	if err != nil {
		slog.Error("a line can't be printed", "err", err)
		return
	}
	p.out.Lock()
	defer p.out.Unlock()
	_, _ = os.Stdout.Write(append(raw, '\n'))
}

func (p *program) run(c command) {
	cl := p.root
	if c.Grant != nil {
		cl = cl.WithGrant(*c.Grant.core())
	}
	ok, err := p.do(cl, c)
	if err != nil {
		p.print(object{"id": c.ID, "error": problem(err)})
		return
	}
	p.print(object{"id": c.ID, "ok": ok})
}

func problem(err error) any {
	slog.Info("an error", "err", err)
	var e *core.Error
	code := core.Code("")
	if errors.As(err, &e) {
		code = e.Code
	}
	return object{"code": code, "retryable": client.IsRetryable(err), "unreachable": client.IsUnreachable(err)}
}

func (p *program) do(cl *client.Client, c command) (any, error) {
	ctx := context.Background()
	switch c.Op {
	case "create":
		return cl.Create(ctx, client.NewThread{Scope: c.Scope, Labels: c.Labels, Runtime: c.Runtime, Bot: c.Bot})
	case "submit":
		in := client.Input{Text: c.Text, Messages: c.Messages, Key: c.Key}
		if c.Mode == "steer" {
			in.Mode = client.Steer
		}
		got, err := cl.Submit(ctx, c.Thread, in)
		return object{"turn": got.Turn, "created": got.Created, "steered": got.Steered}, err
	case "answer":
		got, err := cl.Answer(ctx, c.Thread, c.Turn, c.Key, c.Answer)
		return object{"accepted": got.Accepted, "refusal": got.Refusal}, err
	case "cancel":
		switch {
		case c.Turn != "":
			return nil, cl.CancelTurn(ctx, c.Turn)
		case c.Tree != "":
			return nil, cl.CancelTree(ctx, c.Tree)
		}
		return nil, cl.CancelThread(ctx, c.Thread)
	case "delete":
		if c.Tree != "" {
			return nil, cl.DeleteTree(ctx, c.Tree)
		}
		return nil, cl.Delete(ctx, c.Thread)
	case "events":
		page, err := cl.Events(ctx, c.Thread, c.After, c.Limit)
		events := []event{}
		for _, e := range page.Events {
			events = append(events, toEvent(e))
		}
		return object{"events": events, "last_seq": page.LastSeq}, err
	case "put_bot":
		b, created, err := cl.PutBot(ctx, client.NewBot{Name: c.Name, Runtime: c.Runtime, Refs: c.Refs})
		return toBot(b, &created), err
	case "list_threads", "all_threads", "list_runners", "all_runners":
		return list(ctx, cl, c)
	case "list_turns", "all_turns":
		return listTurns(ctx, cl, c)
	case "list_tenants", "all_tenants", "list_runtimes", "all_runtimes":
		return listNames(ctx, cl, c)
	case "get_bot":
		b, err := cl.GetBot(ctx, c.Name, c.Version)
		return toBot(b, nil), err
	case "subscribe":
		from := client.After(c.Cursor)
		if c.Cursor == "" && c.Start == "beginning" {
			from = client.Beginning()
		}
		ctx, stop := context.WithCancel(ctx)
		p.mu.Lock()
		p.following[c.Sub] = stop
		p.mu.Unlock()
		go p.follow(ctx, c.Sub, cl.Subscribe(c.Selector.rule(), from))
		return nil, nil
	case "unsubscribe":
		p.mu.Lock()
		defer p.mu.Unlock()
		if stop := p.following[c.Sub]; stop != nil {
			stop()
		}
		return nil, nil
	case "login":
		return p.setSession(c.Session, c.Login, c.Times), nil
	case "asked":
		return p.asked(c.Session), nil
	case "close_streams":
		p.bff.CloseStreams(c.Session)
		return nil, nil
	}
	return nil, fmt.Errorf("there is no op %q", c.Op)
}

func (p *program) follow(ctx context.Context, sub string, s *client.Subscription) {
	var texts client.Texts
	for u, err := range s.Updates(ctx) {
		if err != nil {
			end := object{}
			if ctx.Err() == nil {
				end["error"] = problem(err)
			}
			p.print(object{"sub": sub, "end": end})
			return
		}
		say := object{}
		switch {
		case u.Event != nil:
			say["type"], say["cursor"], say["event"] = "event", u.Cursor, toEvent(*u.Event)
		case u.Text != nil:
			say["type"], say["text"] = "text", text(*u.Text)
		case u.Reload:
			say["type"], say["cursor"] = "reload", u.Cursor
		default:
			say["type"], say["cursor"], say["live"] = "checkpoint", u.Cursor, u.Live
		}
		if step, changed := texts.Add(u); changed {
			say["step"] = text{step.Thread, step.Turn, step.StepKey, step.Attempt, step.Offset, step.Text}
		}
		p.print(object{"sub": sub, "update": say})
	}
}
